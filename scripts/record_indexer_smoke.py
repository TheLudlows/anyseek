"""Paused background build: real HTTP writes, deletion and namespace isolation after restart."""
import concurrent.futures
import time
from record_service_smoke import operation
from anyseek_client import write_one


def concurrent_checkpoint(call, prefix, pause, started):
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        job = pool.submit(call, 'PATCH', prefix, status=(200, 429))
        try:
            deadline = time.monotonic() + 10
            while not started.exists():
                if job.done():
                    result = job.result()
                    assert result.get('code') == 'busy', result
                    return None
                assert time.monotonic() < deadline, 'Indexer did not fix its input snapshot'
                time.sleep(.01)
            request = {'operation_id': operation(), 'record_id': 'concurrent',
                       'expected': 'Absent', 'document': {'body': 'alpha concurrent'}}
            receipt = pool.submit(write_one, call, prefix, request).result(timeout=5)['receipt']
            deletion = {'operation_id': operation(), 'record_id': 'old',
                        'expected': {'Match': 1}, 'document': None}
            pool.submit(write_one, call, prefix, deletion).result(timeout=5)
            page = pool.submit(call, 'POST', prefix + '/query', {'query': 'alpha'}).result(timeout=5)
            assert {hit['record']['record_id'] for hit in page['hits']} == {'peer', 'concurrent'}, page
            call('POST', prefix + '/query', {'query': 'alpha'}, tenant='other', status=403)
        finally:
            pause.unlink(missing_ok=True)
        result = job.result(timeout=30)
        if result.get('code') == 'busy':
            return None
        assert result['indexed_seq'] == 2 and result['visible_seq'] == 4, result
        return request, receipt


def exercise(call, restart_with, work, faults):
    assert faults, 'Indexer pause requires the explicit fault-injection binary'
    pause = work / 'indexer.pause'
    started = pause.with_suffix('.started')
    try:
        restart_with({'ANYSEEK_INDEXER_PAUSE_FILE': str(pause)})
        # A live writer can temporarily exhaust the same collection's I/O.
        # Retry with a fresh collection so the accepted build still replays
        # writes committed after its paused capture.
        for attempt in range(6):
            collection = f'background-{attempt}' if attempt else 'background'
            prefix = f'/api/v1/index/{collection}'
            started.unlink(missing_ok=True)
            call('POST', '/api/v1/index', {'operation_id': operation(), 'collection_id': collection,
                 'config': {'index_name': 'background index acceptance', 'schema': [{'field': 'body', 'field_type': 'Text'}]}})
            for identity in ['old', 'peer']:
                write_one(call, prefix, {'operation_id': operation(), 'record_id': identity,
                      'expected': 'Absent', 'document': {'body': 'alpha original'}})
            pause.write_text('pause until concurrent operations finish')
            captured = concurrent_checkpoint(call, prefix, pause, started)
            if captured is not None:
                request, receipt = captured
                break
            print(f'RETRY indexer explicit Busy: {collection}', flush=True)
            time.sleep(.1)
        else:
            raise AssertionError('Indexer never accepted the concurrent checkpoint')
        restart_with({})
        assert write_one(call, prefix, request)['receipt'] == receipt
        page = call('POST', prefix + '/query', {'query': 'alpha'})
        assert {hit['record']['record_id'] for hit in page['hits']} == {'peer', 'concurrent'}, page
        call('POST', prefix + '/query', {'query': 'alpha'}, tenant='other', status=403)
        indexed = call('PATCH', prefix)
        assert indexed['indexed_seq'] == indexed['visible_seq'] == 4, indexed
        print('PASS Indexer HTTP: concurrent acknowledged write, record deletion, namespace isolation without cancellation, complete restart tail', flush=True)
    finally:
        pause.unlink(missing_ok=True)
        started.unlink(missing_ok=True)
