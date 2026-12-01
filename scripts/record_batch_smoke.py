"""Real HTTP batch writes, original-identity recovery and lost responses."""
import json
import os
import pathlib
import socket
import time
from urllib.parse import urlsplit
from anyseek_client import anyseekClient
from record_service_smoke import operation


def exercise(call, restart, directory, faults, base, master):
    path = '/api/v1/index/committed'
    root = pathlib.Path(directory) / 'data'
    existing = set(root.glob('collections/*/*/*'))
    call('POST', '/api/v1/index', {'operation_id': operation(), 'collection_id': 'committed',
         'config': {'index_name': 'committed', 'schema': [{'field': 'body', 'field_type': 'Text', 'store': True}]}})

    def write(identity):
        return {'operation_id': operation(), 'record_id': identity,
                'expected': 'Absent', 'document': {'body': 'alpha ' + identity}}

    client = anyseekClient(base, "test")
    client.set_default_key(master)
    def submit(rows):
        return client.batch('committed', {'writes': rows})

    collection, = set(root.glob('collections/*/*/*')) - existing
    local = os.environ.get('ANYSEEK_STORAGE_BACKEND', 'local') == 'local'
    pause_indexes = faults and local
    pauses = [collection / ('.test-' + lane + '-consumer-pause') for lane in ['lexical', 'vector']]
    if pause_indexes:
        for pause in pauses:
            pause.write_text('pause')
    first, conflict, later = write('r'), write('r'), write('s')
    call('POST', path + '/batch', {'writes': []}, status=400)
    result = submit([first, conflict, later])
    assert [r['code'] for r in result['results']] == ['applied', 'conflict', 'applied'], result
    assert result['results'][1]['code'] == 'conflict'
    progress = client.index_progress('committed')
    assert progress['committed_seq'] == 2, progress
    assert not any(k in progress for k in ['durable_seq', 'completed_seq', 'materialized_seq'])
    if pause_indexes:
        assert progress['lexical_seq'] == progress['vector_seq'] == 0, progress
        for pause in pauses:
            pause.unlink()
        print('PASS local batch receipts confirm queryable writes while both index consumers are paused', flush=True)
    if not local:
        assert progress['lexical_seq'] == progress['vector_seq'] == 2, progress
    assert not (collection / 'intake').exists()
    receipt = result['results'][0]['receipt']
    assert client.operation_status('committed', first['operation_id'])['receipt'] == receipt
    restart({})
    replay = submit([first, conflict, later])
    assert replay['results'][0]['receipt'] == receipt
    assert replay['results'][2]['receipt'] == result['results'][2]['receipt']
    print('PASS batch HTTP: mixed results, later execution, Record progress, retry and restart', flush=True)
    if not faults:
        return

    # Queue two independent HTTP requests behind an explicit test-only drain barrier.
    from concurrent.futures import ThreadPoolExecutor
    pause_queue = pathlib.Path(directory) / 'committed-queue-pause'
    trace = pathlib.Path(directory) / 'committed-batches'
    pause_queue.write_text('pause')
    restart({'ANYSEEK_COMMITTED_PAUSE_FILE': str(pause_queue), 'ANYSEEK_RECORD_BATCH_TRACE': str(trace)})
    def queued(count):
        deadline = time.monotonic() + 10
        marker = pause_queue.with_suffix('.queued')
        while not marker.exists() or marker.read_text() != str(count):
            assert time.monotonic() < deadline, 'requests did not enter committed queue'
            time.sleep(.01)
    a, b = write('cross-a'), write('cross-b')
    with ThreadPoolExecutor(max_workers=3) as pool:
        left = pool.submit(submit, [a]); queued(1)
        right = pool.submit(submit, [b]); queued(2)
        conflict_future = pool.submit(submit, [write('cross-a')]); queued(3)
        pause_queue.unlink()
        assert left.result()['results'][0]['receipt']['record_id'] == 'cross-a'
        assert right.result()['results'][0]['receipt']['record_id'] == 'cross-b'
        assert conflict_future.result()['results'][0]['code'] == 'conflict'
    assert [int(line.split()[1]) for line in trace.read_text().splitlines()] == [2], trace.read_text()
    # Same two new commands submitted serially require two physical publications.
    # The queue gate above creates deterministic backlog, not a latency benchmark.
    trace.unlink()
    restart({'ANYSEEK_RECORD_BATCH_TRACE': str(trace)})
    for identity in ['serial-a', 'serial-b']:
        assert submit([write(identity)])['results'][0]['code'] == 'applied'
    assert [int(line.split()[1]) for line in trace.read_text().splitlines()] == [1, 1], trace.read_text()
    print('PASS publication comparison: two queued commands = 1 WAL publication; two serial commands = 2', flush=True)
    # Failure in another request must not downgrade a known replay's HTTP result.
    pause_queue.write_text('pause'); pause_queue.with_suffix('.queued').unlink()
    unknown, tail = write('cross-unknown'), write('cross-tail')
    restart({'ANYSEEK_COMMITTED_PAUSE_FILE': str(pause_queue), 'ANYSEEK_RECORD_FAULT': 'after_durable',
             'ANYSEEK_RECORD_FAULT_NONCE': unknown['operation_id']['nonce']})
    with ThreadPoolExecutor(max_workers=3) as pool:
        known = pool.submit(call, 'POST', path + '/batch', {'writes': [a]}); queued(1)
        uncertain = pool.submit(call, 'POST', path + '/batch', {'writes': [unknown]}); queued(2)
        untouched = pool.submit(call, 'POST', path + '/batch', {'writes': [write('cross-unknown'), tail]}); queued(4)
        pause_queue.unlink()
        assert known.result()['results'][0]['code'] == 'applied'
        assert uncertain.result()['results'][0]['code'] == 'durable_pending'
        assert [r['code'] for r in untouched.result()['results']] == ['not_attempted', 'not_attempted']
    restart({})
    assert submit([unknown, tail])['results'][0]['code'] == 'applied'
    print('PASS cross-request HTTP batching: one durable publication, independent replies, conflicts and uncertain ranges', flush=True)

    # A pre-publication Busy must preserve an already-known replay in the same request.
    busy = write('busy-with-replay')
    restart({'ANYSEEK_RECORD_FAULT': 'busy_before_append', 'ANYSEEK_RECORD_FAULT_NONCE': busy['operation_id']['nonce']})
    interrupted = call('POST', path + '/batch', {'writes': [a, busy]})
    assert [row['code'] for row in interrupted['results']] == ['applied', 'busy'], interrupted
    restart({})
    assert submit([busy])['results'][0]['code'] == 'applied'
    print('PASS Busy preserves the earlier replay receipt and original-ID retry', flush=True)

    # Authorization owns work even if the client drops the socket while waiting.
    pause = pathlib.Path(directory) / 'batch-authorized-pause'
    pause.write_text('pause')
    restart({'ANYSEEK_AUTHORIZED_PAUSE_COLLECTION': 'committed', 'ANYSEEK_AUTHORIZED_PAUSE_FILE': str(pause)})
    lost = write('lost')
    payload = json.dumps({'writes': [lost]}).encode()
    address = urlsplit(base)
    stream = socket.create_connection((address.hostname, address.port), timeout=5)
    stream.sendall((f'POST {path}/batch HTTP/1.1\r\nHost: localhost\r\napikey: {master}\r\nX-AnySeek-Tenant: test\r\n'
                    f'Content-Type: application/json\r\nContent-Length: {len(payload)}\r\nConnection: close\r\n\r\n').encode() + payload)
    deadline = time.monotonic() + 10
    while not pause.with_suffix('.started').exists():
        assert time.monotonic() < deadline, 'authorized request did not start'
        time.sleep(.01)
    stream.close()
    pause.unlink()
    while True:
        status = client.operation_status('committed', lost['operation_id'])
        if status['receipt'] is not None:
            break
        assert time.monotonic() < deadline, 'cancelled request did not commit'
        time.sleep(.02)
    restart({})
    assert submit([lost])['results'][0]['receipt'] == status['receipt']

    for fault, outcome in [
        ('busy_before_append', 'busy'),
        ('after_append_unknown', 'outcome_unknown'),
        ('after_durable', 'durable_pending'),
    ]:
        new, conflict_new, suffix = write(fault), write(fault), write(fault + '-tail')
        conflict_new['expected'] = {'Match': 99}
        commands = [first, conflict, new, conflict_new, suffix]
        restart({'ANYSEEK_RECORD_FAULT': fault, 'ANYSEEK_RECORD_FAULT_NONCE': new['operation_id']['nonce']})
        result = submit(commands)
        assert result['results'][0]['receipt'] == receipt
        assert result['results'][1]['code'] == 'conflict', result
        assert result['results'][2]['code'] == outcome, result
        if outcome == 'busy':
            assert [r['code'] for r in result['results'][3:]] == ['conflict', 'applied'], result
        else:
            assert [r['code'] for r in result['results'][3:]] == ['not_attempted', 'not_attempted'], result
            progress = client.index_progress('committed')
            assert progress['recovery_required'] and progress['committed_seq'] is None, progress
        restart({})
        retried = submit(commands)
        assert [r['code'] for r in retried['results']] == ['applied', 'conflict', 'applied', 'conflict', 'applied'], retried
        assert retried['results'][0]['receipt'] == receipt
        assert client.operation_status('committed', new['operation_id'])['receipt'] == retried['results'][2]['receipt']
    print('PASS batch HTTP faults: disconnect, busy and uncertain item scopes, original-id restart recovery', flush=True)
