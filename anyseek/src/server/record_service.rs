#![allow(clippy::approx_constant)]

//! Tenant-scoped storage service. Upstream authenticates users; one configured
//! service credential protects requests and the gateway supplies the namespace.
mod admission;
mod cold;
mod residency;
mod shutdown;
mod diagnostics;
mod entity;
pub(crate) mod local;
#[cfg(test)]
#[path = "record_service/entity_tests.rs"]
mod entity_tests;
#[cfg(test)]
#[path = "record_service/diagnostic_tests.rs"]
mod diagnostic_tests;
#[cfg(test)]
#[path = "record_service/event_time_tests.rs"]
mod event_time_tests;
use super::api_types::{
    CreateIndexRequest, EventTimeRequest, FieldRequest, GetDocumentRequest, MAX_MIXED_NPROBE,
    SearchRequestObject, TimeAnnRequest, TimeEntityRecall, TimeEntityRequest, TimeTextRequest,
    TimeVectorRecall, TimeVectorRequest,
};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Extension, Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use anyseek::{
    resources::{Governor, Scope as ResourceScope, residency::{Pin as ResidencyPin, Residency}},
    catalog::{
        Catalog, CatalogCommand, CatalogError, CatalogRequest, CollectionEntry, MASTER,
    },
    index::{FrequentwordType, IndexMetaObject, LexicalSimilarity},
    index::Clustering,
    record::{
        EventTimeError, EventTimeResult, OperationId, RecordConfig, RecordCursor, RecordError, RecordPartition, RecordQuery,
        TimeMixedQuery, TimeVectorQuery, TimeVectorResult,
        RecordWrite, DataOutputPermit, S3CompatibleRecordConfig, IndependentItem, GroupMutation, GroupRead, GroupReadResult, GroupReplace, GroupWithdrawal,
    },
    vector::{Inference, Precision, Quantization},
    vector_similarity::{AnnMode, VectorSimilarity},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path as FsPath, PathBuf},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::sync::{Mutex, RwLock, Semaphore};

tokio::task_local! { static AUTHENTICATED: String; }
tokio::task_local! { static REQUEST_DEADLINE: tokio::time::Instant; }
tokio::task_local! { static EVENT_TIME_READ: Arc<std::sync::atomic::AtomicBool>; }
tokio::task_local! { static ROUTED_COLLECTION: Option<admission::RoutedCollection>; }
#[derive(Clone)]
struct Principal(String);

const TENANT_HEADER: &str = "x-anyseek-tenant";
const ERROR_CODE_HEADER: &str = "x-anyseek-error-code";
const EVENT_TIME_QUERY_PATH: &str = "/api/v1/index/{id}/event-time/query";
const EVENT_TIME_CHECKPOINT_PATH: &str = "/api/v1/event-time-checkpoints";

const MAX_BODY: usize = 2 * 1024 * 1024;
const MAX_RESPONSE: usize = 16 * 1024 * 1024;
#[derive(Clone, Debug)]
struct Error(StatusCode, &'static str, String);
impl Error {
    fn body(&self) -> Value {
        json!({"code":self.1,"message":self.2})
    }
}
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let mut response = (self.0, Json(self.body())).into_response();
        response.headers_mut().insert(ERROR_CODE_HEADER, header::HeaderValue::from_static(self.1));
        response
    }
}
impl From<CatalogError> for Error {
    fn from(e: CatalogError) -> Self {
        let (status, code) = match &e {
            CatalogError::Busy => (StatusCode::TOO_MANY_REQUESTS, "busy"),
            CatalogError::Unauthorized => (StatusCode::FORBIDDEN, "unauthorized"),
            CatalogError::Rejected(_) => (StatusCode::BAD_REQUEST, "rejected"),
            CatalogError::Conflict(_) => (StatusCode::CONFLICT, "conflict"),
            CatalogError::OperationExpired => (StatusCode::GONE, "operation_expired"),
            CatalogError::OutcomeUnknown(_) => (StatusCode::SERVICE_UNAVAILABLE, "outcome_unknown"),
            CatalogError::RecoveryRequired => {
                (StatusCode::SERVICE_UNAVAILABLE, "recovery_required")
            }
            CatalogError::Storage(_) => (StatusCode::SERVICE_UNAVAILABLE, "storage_error"),
        };
        Self(status, code, e.to_string())
    }
}
impl From<RecordError> for Error {
    fn from(e: RecordError) -> Self {
        let (status, code) = match &e {
            RecordError::Busy => (StatusCode::TOO_MANY_REQUESTS, "busy"),
            RecordError::ClockUncertain => (StatusCode::SERVICE_UNAVAILABLE, "clock_uncertain"),
            RecordError::Rejected(_) => (StatusCode::BAD_REQUEST, "rejected"),
            RecordError::GroupWithdrawalUnsupported => (StatusCode::BAD_REQUEST, "group_withdrawal_unsupported"),
            RecordError::Conflict(_) => (StatusCode::CONFLICT, "conflict"),
            RecordError::OperationExpired => (StatusCode::GONE, "operation_expired"),
            RecordError::DurablePending(_) => (StatusCode::SERVICE_UNAVAILABLE, "durable_pending"),
            RecordError::OutcomeUnknown(_) => (StatusCode::SERVICE_UNAVAILABLE, "outcome_unknown"),
            RecordError::RecoveryRequired => (StatusCode::SERVICE_UNAVAILABLE, "recovery_required"),
            RecordError::Storage(_) => (StatusCode::SERVICE_UNAVAILABLE, "storage_error"),
        };
        Self(status, code, e.to_string())
    }
}
impl From<EventTimeError> for Error {
    fn from(error: EventTimeError) -> Self {
        match error {
            EventTimeError::Unavailable(reason) => Self(StatusCode::BAD_REQUEST, "event_time_unavailable", reason.into()),
            EventTimeError::Budget(reason) => Self(StatusCode::BAD_REQUEST, "event_time_budget", reason.into()),
            EventTimeError::Record(error) => error.into(),
        }
    }
}
fn bad(message: impl ToString) -> Error {
    Error(StatusCode::BAD_REQUEST, "rejected", message.to_string())
}
fn storage(message: impl ToString) -> Error {
    Error(
        StatusCode::SERVICE_UNAVAILABLE,
        "storage_error",
        message.to_string(),
    )
}
fn not_found() -> Error {
    Error(
        StatusCode::NOT_FOUND,
        "not_found",
        "record or collection not found".into(),
    )
}
fn parse<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(bytes).map_err(bad)
}
fn verifier(raw: &[u8]) -> String {
    Sha256::digest(raw)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
fn key_bytes(text: &str) -> Result<Vec<u8>, Error> {
    let bytes = STANDARD
        .decode(text)
        .map_err(|_| bad("invalid API key encoding"))?;
    if bytes.len() != 32 {
        return Err(bad("API key must contain 32 random bytes"));
    }
    Ok(bytes)
}
fn control_id(id: &OperationId) -> Result<(), Error> {
    if id.nonce.is_empty() || id.nonce.len() > 256 {
        return Err(bad("operation nonce length must be 1..256 bytes"));
    }
    if id.nonce.starts_with("sys:") {
        return Err(bad("reserved operation namespace"));
    }
    Ok(())
}
fn internal_id(nonce: String) -> OperationId {
    OperationId::new(nonce)
}
async fn owned<T: Send + 'static>(
    work: impl Future<Output = Result<T, Error>> + Send + 'static,
) -> Result<T, Error> {
    let scope = ResourceScope::current();
    let principal = AUTHENTICATED.try_with(Clone::clone).ok();
    let collection = ROUTED_COLLECTION.try_with(Clone::clone).ok().flatten();
    // Keep large storage futures out of the nested task-local envelopes.
    let work = Box::pin(work);
    anyseek::resources::spawn_owned(async move {
        let work = async move { match scope { Some(scope) => scope.run(work).await, None => work.await } };
        ROUTED_COLLECTION.scope(collection, async move {
            match principal { Some(principal) => AUTHENTICATED.scope(principal, work).await, None => work.await }
        }).await
    }).await.map_err(|e| {
        Error(
            StatusCode::SERVICE_UNAVAILABLE,
            "outcome_unknown",
            e.to_string(),
        )
    })?
}

/// Keep data-validity checks at the transport handoff; credentials are checked at admission.
#[derive(Clone)]
enum TransportData {
    Record(DataOutputPermit),
    Query(Arc<QueryOutput>),
    Entity(Arc<entity::Output>),
}

struct QueryOutput {
    record: DataOutputPermit,
    catalog: anyseek::catalog::CatalogFrameGeneration,
    deadline: tokio::time::Instant,
}

impl QueryOutput {
    fn check_deadline(&self) -> Result<(), Error> {
        if tokio::time::Instant::now() >= self.deadline {
            return Err(output_timeout());
        }
        Ok(())
    }

    fn try_handoff<T>(&self, handoff: impl FnOnce() -> T) -> Result<Option<T>, Error> {
        // The Record fence is pinned. Only try the Catalog lock while holding it.
        let catalog = self.catalog.try_pin()?;
        self.check_deadline()?;
        Ok(catalog.map(|_guard| handoff()))
    }

    fn deliver<T>(&self, handoff: impl FnOnce() -> T) -> Result<T, Error> {
        self.check_deadline()?;
        self.record.deliver(|| self.try_handoff(handoff))??.ok_or(CatalogError::Busy.into())
    }

    async fn deliver_after_publication<T>(&self, handoff: impl FnOnce() -> T) -> Result<T, Error> {
        let mut handoff = Some(handoff);
        let delivery = async {
            loop {
                self.check_deadline()?;
                let delivered = self.record.deliver_after_publication(|| {
                    self.try_handoff(|| handoff.take().unwrap()())
                }).await??;
                if let Some(value) = delivered {
                    return Ok(value);
                }
                // Use the pin granted by the Catalog queue for this handoff.
                // If Record is publishing, release Catalog before waiting on it.
                let _catalog = self.catalog.pin().await?;
                if let Some(value) = self.record.try_deliver_after_publication(|| {
                    self.check_deadline()?;
                    Ok(handoff.take().unwrap()())
                })? {
                    return value;
                }
            }
        };
        tokio::time::timeout_at(self.deadline, delivery).await.unwrap_or_else(|_| Err(output_timeout()))
    }
}

fn output_timeout() -> Error {
    Error(StatusCode::SERVICE_UNAVAILABLE, "output_timeout", "output delivery deadline exceeded".into())
}

struct DataBody {
    bytes: Option<Bytes>,
    data: Option<TransportData>,
    pending: Option<(anyseek::resources::Task<Result<(), Error>>, futures::future::AbortHandle)>,
    deadline: Option<tokio::time::Instant>,
}
impl Drop for DataBody {
    fn drop(&mut self) {
        if let Some((_, abort)) = &self.pending { abort.abort(); }
    }
}
impl http_body::Body for DataBody {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, std::io::Error>>> {
        loop {
            if let Some((waiter, _)) = self.pending.as_mut() {
                let result = std::task::ready!(Pin::new(waiter).poll(cx));
                self.pending = None;
                if let Err(error) = result.map_err(storage).and_then(|result| result) {
                    self.bytes = None;
                    let kind = if error.1 == "output_timeout" { std::io::ErrorKind::TimedOut } else { std::io::ErrorKind::PermissionDenied };
                    return Poll::Ready(Some(Err(std::io::Error::new(kind, error.2))));
                }
            }
            if self.bytes.is_none() { return Poll::Ready(None); }
            let data = self.data.clone();
            match deliver(data.as_ref(), || self.bytes.take().map(http_body::Frame::data)) {
                Ok(frame) => return Poll::Ready(frame.map(Ok)),
                Err(_) => {
                    // A ready waiter can race the next publication. Bound the
                    // entire retry loop, not just each individual mutex wait.
                    if self.deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                        self.bytes = None;
                        return Poll::Ready(Some(Err(std::io::Error::new(std::io::ErrorKind::TimedOut,
                            output_timeout().2))));
                    }
                    // A body may not be polled again until the client is ready.
                    // An independently polled waiter releases the mutex promptly;
                    // never leave its reserved permit in a backpressured body.
                    // Recheck the fence above at actual frame handoff, since a
                    // later publication may start after this waiter completes.
                    let (abort, registration) = futures::future::AbortHandle::new_pair();
                    let deadline = self.deadline;
                    let waiter = anyseek::resources::spawn_owned(async move {
                        let wait = async {
                            let publication = deliver_after_publication(data.as_ref(), || ());
                            match deadline {
                                Some(deadline) => tokio::time::timeout_at(deadline, publication).await
                                    .unwrap_or_else(|_| Err(output_timeout())),
                                None => publication.await,
                            }
                        };
                        futures::future::Abortable::new(wait, registration)
                            .await.unwrap_or_else(|_| Err(storage("output wait cancelled")))
                    });
                    self.pending = Some((waiter, abort));
                }
            }
        }
    }
}

fn transport_data(response: &Response) -> Option<TransportData> {
    response.extensions().get::<TransportData>().cloned()
}

fn response<T: Serialize>(value: T) -> Result<Response, Error> {
    protected(Ok(value))
}
fn deliver<T>(data: Option<&TransportData>, handoff: impl FnOnce() -> T) -> Result<T, Error> {
    match data {
        Some(TransportData::Record(data)) => data.deliver(handoff).map_err(Error::from),
        Some(TransportData::Query(data)) => data.deliver(handoff),
        Some(TransportData::Entity(data)) => data.deliver(handoff),
        None => Ok(handoff()),
    }
}
async fn deliver_after_publication<T>(data: Option<&TransportData>, handoff: impl FnOnce() -> T) -> Result<T, Error> {
    match data {
        Some(TransportData::Record(data)) => data.deliver_after_publication(handoff).await.map_err(Error::from),
        Some(TransportData::Query(data)) => data.deliver_after_publication(handoff).await,
        Some(TransportData::Entity(data)) => data.deliver_after_publication(handoff).await,
        None => Ok(handoff()),
    }
}
fn protected<T: Serialize>(result: Result<T, Error>) -> Result<Response, Error> {
    protected_data(result, None)
}
fn protected_data<T: Serialize>(
    result: Result<T, Error>, data: Option<DataOutputPermit>,
) -> Result<Response, Error> {
    let response = encode_data_response(result, data.map(TransportData::Record))?;
    let data = transport_data(&response);
    deliver(data.as_ref(), || response)
}
async fn protected_after_publication<T: Serialize>(
    result: Result<T, Error>,
    data: DataOutputPermit,
) -> Result<Response, Error> {
    let response = encode_data_response(result, Some(TransportData::Record(data)))?;
    let data = transport_data(&response);
    deliver_after_publication(data.as_ref(), || response).await
}
fn encode_data_response<T: Serialize>(
    result: Result<T, Error>, data: Option<TransportData>,
) -> Result<Response, Error> {
    // Persistence outcome errors contain no result body. Preserve their retry
    // classification after a data fence. Successful data and other errors keep the data barrier.
    let data = if matches!(&result, Err(Error(_, "durable_pending" | "outcome_unknown", _))) { None } else { data };
    let encoded = match result {
        Ok(value) => admission::encode(&value)
            .map(|bytes| (StatusCode::OK, bytes))
            .map_err(|error| if error.is_io() { bad("response budget exceeded; reduce page size") } else { storage("response serialization failed") }),
        Err(error) => Err(error),
    };
    let encoded = encoded.and_then(|(status, bytes)| {
        if bytes.len() > MAX_RESPONSE {
            Err(bad("response budget exceeded; reduce page size"))
        } else {
            Ok((status, bytes))
        }
    });
    let (status, bytes, code) = match encoded {
        Ok((status, bytes)) => (status, bytes, None),
        Err(error) => (error.0, error.body().to_string().into_bytes(), Some(error.1)),
    };
    // The response may be produced by an owned task after the HTTP waiter has
    // gone away. Charge its bytes immediately, before the task-local is dropped.
    let bytes: Bytes = bytes.into();
    let bytes = match ResourceScope::current() {
        Some(scope) => Bytes::from_owner(admission::OutputBytes { bytes, _scope: scope, _activity: None }),
        None => bytes,
    };
    let bytes = match data.as_ref() {
        Some(data) => Bytes::from_owner(residency::Output { bytes, _data: data.clone() }),
        None => bytes,
    };
    let mut response = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::new(DataBody {
            bytes: Some(bytes),
            data: data.clone(),
            pending: None,
            deadline: REQUEST_DEADLINE.try_with(|deadline| *deadline).ok(),
        }))
        .unwrap();
    if let Some(code) = code {
        response.headers_mut().insert(ERROR_CODE_HEADER, header::HeaderValue::from_static(code));
    }
    if let Some(data) = data {
        response.extensions_mut().insert(data);
    }
    Ok(response)
}

/// Internal service owner shared by the binary and the local SDK.
pub struct Service {
    master_verifier: Option<String>,
    root: PathBuf,
    catalog: Catalog,
    records: Arc<Residency<RecordPartition>>,
    cold: cold::Registry,
    // Exclude management changes across the entire owned committed request.
    write_gate: Arc<RwLock<()>>,
    control: Arc<Mutex<()>>,
    control_admission: Arc<Semaphore>,
    resources: Arc<Governor>,
    preflight: Arc<Semaphore>,
    control_preflight: Arc<Semaphore>,
    request_timeout: std::time::Duration,
    lifecycle: Arc<anyseek::resources::Lifecycle>,
    shutdown: std::sync::Mutex<Option<shutdown::Shutdown>>,
    reclamation: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    default_nprobe: std::num::NonZeroUsize,
    // Drop after catalog, partitions and mappings: stable across root repair.
    _root_owner: Option<std::fs::File>,
}
impl Service {
    // One bounded maintenance pass per tick. A weak owner releases the service
    // root during idle waits; no per-deletion tasks or unbounded work queue.
    fn start_reclamation(service: &Arc<Self>) {
        let mut task = service.reclamation.lock().unwrap_or_else(|e| e.into_inner());
        if task.is_some() || service.lifecycle.is_stopping() { return; }
        let weak = Arc::downgrade(service);
        let lifecycle = service.lifecycle.clone();
        *task = Some(tokio::spawn(async move {
            let mut generation = 0;
            let mut live_cursor=String::new();
            let mut object_cursor = String::new();
            let mut next_sweep = tokio::time::Instant::now();
            loop {
                tokio::select! {
                    _ = lifecycle.stopped() => break,
                    _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {},
                }
                let Some(service) = weak.upgrade() else { break; };
                let Some(activity) = lifecycle.enter() else { break; };
                let scope = match service.resources.admit("collection-reclamation".into(), anyseek::resources::Lane::Background, 65536) {
                    Ok(scope) => scope,
                    Err(_) => continue,
                };
                let result = activity.run(scope.run(async {
                    // One loaded live partition per tick. Do not retain a map
                    // guard or whole inventory while scheduling maintenance.
                    service.evict_over_budget();
                    let next = service.records.next_for_maintenance(&live_cursor);
                    if let Some((key,partition))=next {live_cursor=key;partition.maintenance_tick().await;}
                    let collection = async {
                        if let Some(entry) = service.catalog.next_deleted_collection(generation).await? {
                            generation = entry.generation;
                            service.reclaim_collection(entry).await?;
                        }
                        Ok::<_,Error>(())
                    }.await;
                    // A failed incarnation must not suppress service-wide
                    // retries for objects whose Catalog row is already gone.
                    if tokio::time::Instant::now() >= next_sweep {
                        next_sweep = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
                        if let Some(config) = service.s3_config("reclamation".into(), 16 * 1024 * 1024)? {
                            object_cursor = RecordPartition::retry_s3_deletions(config, object_cursor.clone()).await?;
                        }
                    }
                    collection
                })).await;
                if let Err(error) = result {
                    if error.1 != "busy" { log::warn!("collection reclamation pending: {}", error.2); }
                }
            }
        }));
    }

    async fn reclaim_collection(self: &Arc<Self>, entry: CollectionEntry) -> Result<bool, Error> {
        let path = self.root.join(entry.directory());
        let remote = self.s3_record_config(&entry)?;
        // Management prepares backup roots before the Catalog snapshot barrier.
        // Take its control gate first; ordinary data requests do not use it.
        let control = self.control.clone().lock_owned().await;
        self.catalog.reclaim_deleted(entry, (self.clone(), control), move |_| async move {
            // A zero-entry pass only takes the owner lock and durably moves the
            // root to trash. Old writers and fixed package readers must finish.
            match RecordPartition::reclaim_deleted_files(&path, 0).await {
                Ok(_) => {}, Err(RecordError::Busy) => { log::debug!("collection reclamation blocked by owner/pin: {}", path.display()); return Ok(false); },
                Err(error) => return Err(error.to_string()),
            }
            if let Some(config) = remote {
                match RecordPartition::reclaim_deleted_s3(config, 16).await {
                    Ok(true) => {}, Ok(false) | Err(RecordError::Busy) => return Ok(false),
                    Err(error) => return Err(error.to_string()),
                }
            }
            RecordPartition::reclaim_deleted_files(&path, 64).await.map_err(|e| e.to_string())
        }).await.map_err(Into::into)
    }

    /// Open the configured server backend and authenticate HTTP with this secret.
    pub async fn open_http(
        root: &FsPath,
        default_nprobe: std::num::NonZeroUsize,
        secret: &str,
    ) -> Result<Arc<Self>, String> {
        if secret.trim().is_empty() {
            return Err("empty service secret".into());
        }
        let verifier = verifier(&Sha256::digest(secret.as_bytes()));
        Self::open(root, default_nprobe, Some(verifier), true).await
    }
    async fn open(
        root: &FsPath,
        default_nprobe: std::num::NonZeroUsize,
        master_verifier: Option<String>,
        allow_create: bool,
    ) -> Result<Arc<Self>, String> {
        let root = root.to_owned();
        tokio::spawn(async move {
            Self::open_owned(&root, default_nprobe, master_verifier, allow_create).await
        })
        .await
        .map_err(|e| e.to_string())?
    }
    async fn open_owned(
        root: &FsPath,
        default_nprobe: std::num::NonZeroUsize,
        master_verifier: Option<String>,
        allow_create: bool,
    ) -> Result<Arc<Self>, String> {
        let parent = root.parent().ok_or("service root requires parent")?;
        let name = root
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or("invalid root name")?;
        let lock_path = parent.join(format!(".seekpower-service-{name}.lock"));
        let root_owner = tokio::task::spawn_blocking(move || {
            let owner = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(lock_path)
                .map_err(|e| e.to_string())?;
            owner.try_lock().map_err(|e| format!("service root is already owned: {e}"))?;
            Ok::<_, String>(owner)
        }).await.map_err(|e| e.to_string())??;
        if !allow_create && !tokio::fs::try_exists(root).await.map_err(|e| e.to_string())? {
            return Err("existing local Catalog directory is missing".into());
        }
        Catalog::resume_initialization(root)
            .await
            .map_err(|e| e.to_string())?;
        let existed = tokio::fs::try_exists(root).await.map_err(|e| e.to_string())?;
        let catalog = if existed {
            Catalog::open(root).await
        } else {
            Catalog::create(root).await
        }
        .map_err(|e| e.to_string())?;
        catalog
            .require_service_completion(root)
            .await
            .map_err(|e| e.to_string())?;
        let records = Arc::new(residency::table(master_verifier.is_some())?);
        let service = Arc::new(Self {
            master_verifier,
            root: root.into(),
            catalog,
            records,
            cold: cold::Registry::default(),
            write_gate: Arc::new(RwLock::new(())),
            control: Arc::new(Mutex::new(())),
            control_admission: Arc::new(Semaphore::new(16)),
            resources: Governor::from_env()?,
            preflight: Arc::new(Semaphore::new(64)),
            control_preflight: Arc::new(Semaphore::new(16)),
            request_timeout: std::time::Duration::from_secs(30),
            lifecycle: Arc::default(),
            shutdown: std::sync::Mutex::new(None),
            reclamation: std::sync::Mutex::new(None),
            default_nprobe,
            _root_owner: Some(root_owner),
        });
        // Only inspect this owned root and parents derived from known catalog entries.
        // Unpublished partition preparations now live beside their generation directories.
        let entries = service.catalog.collections().await.map_err(|e| e.to_string())?;
        let mut parents = std::collections::BTreeSet::from([root.to_path_buf()]);
        for entry in &entries {
            parents.insert(root.join(entry.directory()).parent().unwrap().to_path_buf());
        }
        tokio::task::spawn_blocking(move || {
            for parent in parents {
                if !parent.exists() { continue; }
                for row in std::fs::read_dir(&parent).map_err(|e| e.to_string())? {
                    let row = row.map_err(|e| e.to_string())?;
                    let name = row.file_name().to_string_lossy().into_owned();
                    if name
                        .strip_prefix(".partition-prepare-")
                        .or_else(|| name.strip_prefix(".s3-service-export-"))
                        .is_some_and(|suffix| {
                            suffix.len() == 32 && suffix.bytes().all(|b| b.is_ascii_hexdigit())
                        })
                        && row.file_type().map_err(|e| e.to_string())?.is_dir()
                    {
                        std::fs::remove_dir_all(row.path()).map_err(|e| e.to_string())?;
                    }
                }
            }
            Ok::<_, String>(())
        }).await.map_err(|e| e.to_string())??;
        for id in service
            .catalog
            .retired_backups()
            .await
            .map_err(|e| e.to_string())?
        {
            if let Err(error) =
                cleanup_retired_backup(&service.root,&id).await
            {
                log::warn!("retired backup cleanup pending: {error}");
            }
        }
        let http = service.master_verifier.is_some();
        if http {
            service.s3_config("startup".into(), MAX_BODY as u64).map_err(|e| e.2)?;
        }
        for entry in entries.into_iter().filter(|entry| !entry.deleted && (!http || !entry.active)) {
            if entry.active {
                service.finish_collection(entry).await.map_err(|e| e.2)?;
            } else {
                let scope = service.recovery_scope(&entry).map_err(|e| e.2)?;
                scope.run(service.finish_collection(entry)).await.map_err(|e| e.2)?;
            }
        }
        Ok(service)
    }
    fn s3_record_config(&self, entry: &CollectionEntry) -> Result<Option<S3CompatibleRecordConfig>, Error> {
        self.s3_config(entry.scope(), entry.config.max_journal_bytes)
    }
    fn s3_config(&self, partition_id: String, journal_bytes: u64) -> Result<Option<S3CompatibleRecordConfig>, Error> {
        if self.master_verifier.is_none() { return Ok(None); }
        let backend = std::env::var("ANYSEEK_STORAGE_BACKEND").unwrap_or_else(|_| "local".into());
        if backend == "local" { return Ok(None); }
        if backend != "s3" {
            return Err(Error(StatusCode::BAD_REQUEST, "storage_config",
                "ANYSEEK_STORAGE_BACKEND must be local or s3".into()));
        }
        let required = |name: &str| std::env::var(name).map_err(|_| Error(
            StatusCode::INTERNAL_SERVER_ERROR, "storage_config",
            format!("missing required environment variable {name}"),
        ));
        let endpoint = required("ANYSEEK_S3_ENDPOINT")?;
        let bucket = required("ANYSEEK_S3_BUCKET")?;
        let access_key_id = required("ANYSEEK_S3_ACCESS_KEY_ID")?;
        let secret_access_key = required("ANYSEEK_S3_SECRET_ACCESS_KEY")?;
        let region = std::env::var("ANYSEEK_S3_REGION").unwrap_or_else(|_| "us-east-1".into());
        let allow_http = std::env::var("ANYSEEK_S3_ALLOW_HTTP")
            .map(|value| value == "1" || value.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let max_object_bytes = std::env::var("ANYSEEK_S3_MAX_OBJECT_BYTES")
            .ok().and_then(|value| value.parse::<usize>().ok()).unwrap_or(64 * 1024 * 1024);
        let max_tail_blocks = std::env::var("ANYSEEK_S3_MAX_TAIL_BLOCKS")
            .ok().and_then(|value| value.parse::<usize>().ok()).unwrap_or(1_000_000);
        let max_tail_bytes = usize::try_from(journal_bytes)
            .unwrap_or(usize::MAX).min(1024 * 1024 * 1024).max(1);
        Ok(Some(S3CompatibleRecordConfig {
            authority_path: self.root.join("metadata.sqlite"),
            partition_id,
            owner_epoch: 1,
            endpoint,
            bucket,
            region,
            access_key_id,
            secret_access_key,
            allow_http,
            max_object_bytes,
            max_tail_blocks,
            max_tail_bytes,
        }))
    }

    async fn open_partition(&self, entry: &CollectionEntry) -> Result<RecordPartition, Error> {
        entry.prepare_parent(&self.root)?;
        let path = self.root.join(entry.directory());
        let remote_config = self.s3_record_config(entry)?;
        let partition = if let Some(remote_config) = remote_config {
            if !entry.active && path.exists() && entry.restore_from.is_none() {
                RecordPartition::resume_initialization(&path, entry.config.max_journal_bytes).await?;
            }
            let service_restore=Catalog::completed_service_restore(&self.root)?;
            let local_backup=entry.restore_from.as_ref().filter(|id| {
                let root=self.root.join(format!("backup-{id}"));root.join("owner").exists() && !root.join("s3-backup.json").exists()
            });
            let adopt=service_restore.as_ref().is_some_and(|r|r.record_seqs.contains_key(&entry.scope())) || local_backup.is_some();
            if adopt {
                if !path.exists() && !entry.active {
                    let id=local_backup.ok_or_else(||storage("certified service restore collection missing"))?;
                    let snapshot=RecordPartition::open(&self.root.join(format!("backup-{id}")),entry.config.max_journal_bytes).await?;
                    snapshot.checkpoint(&path).await?;
                }
                let identity=service_restore.as_ref().map(|r|r.identity.as_str()).or(entry.restore_from.as_deref())
                    .ok_or_else(||storage("missing archive restore identity"))?;
                RecordPartition::adopt_s3_snapshot(&path,entry.config.clone(),remote_config,identity).await?
            } else if entry.active {
                RecordPartition::open_s3(&path,entry.config.clone(),remote_config).await?
            } else if let Some(backup_id)=&entry.restore_from {
                let marker: S3BackupMarker = serde_json::from_slice(
                    &std::fs::read(self.root.join(format!("backup-{backup_id}")).join("s3-backup.json")).map_err(storage)?
                ).map_err(storage)?;
                if marker.backup_id != *backup_id {
                    return Err(storage("S3 backup marker does not match the durable restore intent"));
                }
                if serde_json::to_value(&marker.config).map_err(storage)?
                    != serde_json::to_value(&entry.config).map_err(storage)? {
                    return Err(storage("S3 backup configuration differs from durable restore intent"));
                }
                RecordPartition::restore_s3_backup(
                    &path, entry.config.clone(), remote_config, &marker.bundle_json,
                    256 * 1024 * 1024, 1_000_000, 10 * 1024 * 1024 * 1024usize,
                ).await?
            } else {
                RecordPartition::create_s3(&path, entry.config.clone(), remote_config).await?
            }
        } else {
            if !entry.active {
                RecordPartition::resume_initialization(&path, entry.config.max_journal_bytes).await?;
            }
            if path.exists() {
                RecordPartition::open_for_catalog(&path, &entry.config).await?
            } else if !entry.active {
                if let Some(backup_id) = &entry.restore_from {
                    let backup = RecordPartition::open_for_catalog(
                        &self.root.join(format!("backup-{backup_id}")),
                        &entry.config,
                    )
                    .await?;
                    backup.checkpoint(&path).await?;
                    drop(backup);
                    RecordPartition::open_for_catalog(&path, &entry.config).await?
                } else {
                    RecordPartition::create(&path, entry.config.clone()).await?
                }
            } else {
                return Err(storage(
                    "active collection data missing; refusing empty replacement",
                ));
            }
        };
        Ok(partition)
    }
    async fn authenticate(&self, headers: &HeaderMap) -> Result<String, Error> {
        let principal = match AUTHENTICATED.try_with(Clone::clone) {
            Ok(principal) => principal,
            Err(_) => self.authenticate_credentials(headers).await?,
        };
        if principal == MASTER {
            return Err(bad("X-AnySeek-Tenant is required for tenant data requests"));
        }
        Ok(principal)
    }
    async fn authenticate_credentials(&self, headers: &HeaderMap) -> Result<String, Error> {
        let value = headers.get("apikey").and_then(|v| v.to_str().ok())
            .ok_or_else(|| Error(StatusCode::UNAUTHORIZED, "unauthorized", "service API key required".into()))?;
        if self.master_verifier.as_deref() != Some(verifier(&key_bytes(value)?).as_str()) {
            return Err(Error(StatusCode::UNAUTHORIZED, "unauthorized", "invalid service API key".into()));
        }
        let mut tenants = headers.get_all(TENANT_HEADER).iter();
        let Some(tenant) = tenants.next() else { return Ok(MASTER.into()); };
        if tenants.next().is_some() { return Err(bad("one X-AnySeek-Tenant header is required")); }
        let tenant = tenant.to_str().map_err(bad)?;
        anyseek::catalog::validate_tenant(tenant)?;
        Ok(tenant.to_owned())
    }
    async fn admin(&self, headers: &HeaderMap) -> Result<String, Error> {
        if AUTHENTICATED.try_with(Clone::clone).is_err() {
            self.authenticate_credentials(headers).await?;
        }
        Ok(MASTER.into())
    }
    async fn admit_control(
        &self,
        headers: &HeaderMap,
        admin: bool,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, Error> {
        if admin {
            self.admin(headers).await?;
        } else {
            self.authenticate(headers).await?;
        }
        self.control_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                Error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "busy",
                    "control queue full".into(),
                )
            })
    }
}

// A captured partition must pass the lifecycle check for this generation before use.
#[derive(Clone)]
struct CollectionRecord {
    generation: u64,
    partition: RecordPartition,
    residency: ResidencyPin,
}
impl CollectionRecord {
    fn output_permit(&self) -> Result<DataOutputPermit, RecordError> {
        Ok(self.partition.output_permit()?.with_residency(self.residency.clone()))
    }

    async fn output_permit_after_publication(&self) -> Result<DataOutputPermit, RecordError> {
        Ok(self.partition.output_permit_after_publication().await?.with_residency(self.residency.clone()))
    }
}
impl std::ops::Deref for CollectionRecord {
    type Target = RecordPartition;
    fn deref(&self) -> &RecordPartition { &self.partition }
}

#[derive(Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
struct CollectionCreate {
    #[schema(schema_with = operation_id_schema)]
    operation_id: OperationId,
    #[schema(pattern = "^[a-z][a-z0-9_-]{0,62}$", min_length = 1, max_length = 63)]
    collection_id: String,
    config: CreateIndexRequest,
    #[serde(default)]
    embedding_space_id: Option<String>,
}
// Reuse the shared operation contract without coupling the internal record type to OpenAPI.
fn operation_id_schema() -> utoipa::openapi::Ref {
    utoipa::openapi::Ref::from_schema_name("OperationId")
}
fn record_config(
    request: CreateIndexRequest,
    embedding_space_id: Option<String>,
) -> Result<RecordConfig, Error> {
    if request.index_name.trim().is_empty() {
        return Err(bad("index_name must not be empty"));
    }
    let schema = request.schema.into_iter().map(Into::into).collect();
    let inference = request.vector.map(Inference::from).unwrap_or_default();
    Ok(RecordConfig {
        history: Default::default(),
        index: IndexMetaObject {
            name: request.index_name,
            lexical_similarity: LexicalSimilarity::Bm25fProximity,
            tokenizer: request.tokenizer,
            text_normalization: request.text_normalization,
            field_length_normalization: request.field_length_normalization,
            stop_words: request.stop_words,
            frequent_words: FrequentwordType::English,
            ngram_indexing: 9,
            clustering: Clustering::Auto,
            inference,
        },
        schema,
        embedding_space_id,
        max_records: 10_000,
        max_record_bytes: 1024 * 1024,
        max_operations: 10_000,
        max_journal_bytes: 256 * 1024 * 1024,
        max_candidates: 10_000,
    })
}
fn index_info(entry: &CollectionEntry, stats: anyseek::record::RecordStatistics) -> Result<Value, anyseek::record::RecordError> {
    let schema: Vec<FieldRequest> = entry.config.schema.iter().map(FieldRequest::from).collect();
    Ok(json!({"id":entry.collection_id,"name":entry.config.index.name,"schema":schema,
        "text_normalization":entry.config.index.text_normalization,"field_length_normalization":entry.config.index.field_length_normalization,
        "version":crate::VERSION,"statistics":stats,
        "limits":{"max_journal_bytes":entry.config.max_journal_bytes,"max_candidates":entry.config.max_candidates},
        "vector_dimensions":match &entry.config.index.inference { Inference::External {dimensions,..} => Some(*dimensions), _ => None },
        "embedding_space_id":entry.config.embedding_space_id,"analysis":entry.config.analysis_contract()?}))
}
async fn create_collection(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Result<Response, Error> {
    let request: CollectionCreate =
        parse(&bytes).map_err(|e| Error(e.0, "creation_rejected", e.2))?;
    control_id(&request.operation_id)?;
    let admission = s.admit_control(&headers, false).await?;
    owned(async move {
        let _admission = admission;
        let _control = s.control.lock().await;
        let _writes = s.write_gate.write().await;
        let key = s.authenticate(&headers).await?;
        response(create_collection_locked(&s, key, request).await?)
    })
    .await
}

async fn create_collection_locked(
    s: &Arc<Service>, tenant: String, request: CollectionCreate,
) -> Result<Value, Error> {
    let operation_id = request.operation_id.clone();
    let id = request.collection_id.clone();
    let config = record_config(request.config, request.embedding_space_id)
        .map_err(|e| Error(e.0, "creation_rejected", e.2))?;
    anyseek::record::validate_config(&config)
        .map_err(|e| Error(StatusCode::BAD_REQUEST, "creation_rejected", e.to_string()))?;
    let receipt = s.catalog
        .execute(CatalogRequest {
            operation_id: request.operation_id,
            command: CatalogCommand::PrepareCollection {
                collection_id: id.clone(),
                tenant_id: tenant.clone(),
                config,
            },
        })
        .await?;
    let entry = s
        .catalog
        .collections()
        .await?
        .into_iter()
        .find(|e| e.tenant_id == tenant && e.collection_id == id && e.generation == receipt.seq)
        .ok_or_else(not_found)?;
    if entry.deleted { return Err(bad("collection creation was deleted")); }
    s.finish_collection(entry).await?;
    Ok(json!({"collection_id":id,"operation_id":operation_id}))
}

async fn list_collections(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    let key = s.authenticate(&headers).await?;
    let entries = s.catalog.listing(&key).await?;
    let mut info = vec![];
    let mut data = vec![];
    for entry in entries {
        let p = s.record_entry(entry.clone()).await?;
        data.push(p.output_permit()?);
        let id = entry.collection_id.clone();
        let value = s
            .catalog
            .authorized_generation(
                key.clone(),
                id,
                entry.generation,
                move |_| async move { p.statistics().await },
            )
            .await?;
        match value {
            Ok(stats) => info.push(index_info(&entry, stats)?),
            Err(e) => return protected_data::<Value>(Err(e.into()), Some(DataOutputPermit::combine(data))),
        }
    }
    protected_data(Ok(info), Some(DataOutputPermit::combine(data)))
}
async fn info(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, Error> {
    let key = s.authenticate(&headers).await?;
    let p = s.record(&key, &id).await?;
    let data = p.output_permit()?;
    let value = s
        .catalog
        .authorized_generation(key, id, p.generation, move |entry| async move {
            p.statistics().await.and_then(|stats| index_info(&entry, stats))
        })
        .await?;
    protected_data(value.map_err(Into::into), Some(data))
}
// Committed non-atomic ingestion; derived indexes are asynchronous.
async fn index_progress(State(s): State<Arc<Service>>, headers: HeaderMap, Path(id): Path<String>) -> Result<Response, Error> {
    let key = s.authenticate(&headers).await?;
    let partition = s.record(&key, &id).await?;
    let data = DataOutputPermit::residency_only(partition.residency.clone());
    let progress = s.catalog.authorized_generation(key, id, partition.generation, move |_| async move {
        partition.committed_progress().await
    }).await?;
    protected_data(Ok(progress), Some(data))
}

// Explicit fault binary only, no remote activation path. Pause inside accepted
// authorized work so HTTP tests can distinguish execution from metadata locking.
#[cfg(feature = "fault-injection")]
async fn pause_authorized_for_test(collection: &str) -> Result<(), RecordError> {
    if std::env::var("ANYSEEK_AUTHORIZED_PAUSE_COLLECTION").as_deref() != Ok(collection) { return Ok(()); }
    let Some(path) = std::env::var_os("ANYSEEK_AUTHORIZED_PAUSE_FILE") else { return Ok(()); };
    let path = PathBuf::from(path);
    if !path.exists() { return Ok(()); }
    std::fs::write(path.with_extension("started"), b"accepted")
        .map_err(|e| RecordError::Rejected(e.to_string()))?;
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while path.exists() { tokio::time::sleep(std::time::Duration::from_millis(5)).await; }
    }).await.map_err(|_| RecordError::Busy)
}

async fn record_status(
    State(s): State<Arc<Service>>, headers: HeaderMap, Path((id, record_id)): Path<(String, String)>,
) -> Result<Response, Error> {
    let key = s.authenticate(&headers).await?;
    let p = s.record(&key, &id).await?;
    let data = p.output_permit()?;
    let result = s.catalog.authorized_generation(key, id, p.generation, move |_| async move { p.record_status(&record_id).await }).await?;
    protected_data(result.map_err(Error::from).and_then(|status| status.ok_or_else(not_found)), Some(data))
}
async fn read(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path((id, record_id)): Path<(String, String)>,
    Query(params): Query<GetDocumentRequest>,
) -> Result<Response, Error> {
    let key = s.authenticate(&headers).await?;
    let (result, data) = read_collection(&s, key, id, record_id).await?;
    let value = result.ok_or_else(not_found)
        .map(|mut record| {
            if !params.fields.is_empty() {
                let fields: Vec<_> = params.fields.split(',').collect();
                if let Some(document) = record.document.as_mut() {
                    document.retain(|field, _| fields.contains(&field.as_str()));
                }
            }
            record
        });
    protected_after_publication(value, data).await
}
async fn read_collection(
    service: &Arc<Service>, tenant: String, collection: String, record: String,
) -> Result<(Option<anyseek::record::Record>, DataOutputPermit), Error> {
    let partition = service.record(&tenant, &collection).await?;
    let (value, data) = service.catalog.authorized_generation(
        tenant, collection, partition.generation, move |_| async move {
            let (value, data) = partition.get_with_output(&record).await?;
            Ok::<_, RecordError>((value, data.with_residency(partition.residency.clone())))
        },
    ).await??;
    Ok((value, data))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PageRequest {
    #[serde(default)]
    cursor: Option<RecordCursor>,
    #[serde(default = "page_length")]
    length: usize,
    #[serde(default)]
    fields: Vec<String>,
}
fn page_length() -> usize {
    10
}
async fn iterate(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    let request: PageRequest = parse(&bytes)?;
    let key = s.authenticate(&headers).await?;
    let p = s.record(&key, &id).await?;
    let data = p.output_permit()?;
    let result = s
        .catalog
        .authorized_generation(key, id, p.generation, move |_| async move {
            let mut page = p.page(request.cursor, request.length).await?;
            if !request.fields.is_empty() {
                for record in &mut page.records {
                    if let Some(doc) = record.document.as_mut() {
                        doc.retain(|field, _| request.fields.contains(field));
                    }
                }
            }
            Ok::<_, RecordError>(page)
        })
        .await?;
    protected_data(result.map_err(Into::into), Some(data))
}
// A group is one durable operation, never a wrapper around independent batch writes.
async fn replace_group(
    State(s): State<Arc<Service>>, headers: HeaderMap, Path(id): Path<String>, bytes: Bytes,
) -> Result<Response, Error> {
    let request: GroupReplace = parse(&bytes)?;
    perform_group_mutation(s, headers, id, GroupMutation::Replace(request)).await
}

const GROUP_WITHDRAW_PATH: &str = "/api/v1/index/{id}/group/withdraw";

async fn withdraw_group(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    let request: GroupWithdrawal = parse(&bytes)?;
    perform_group_mutation(s, headers, id, GroupMutation::Withdraw(request)).await
}

async fn perform_group_mutation(
    s: Arc<Service>, headers: HeaderMap, id: String, mutation: GroupMutation,
) -> Result<Response, Error> {
    let key = s.authenticate(&headers).await?;
    owned(async move {
        let operation_id = mutation.operation_id().clone();
        let receipt = mutate_collection_group(&s, key, id, mutation).await?;
        response(json!({"atomic":true,"operation_id":operation_id,"receipt":receipt,
            "expires_at":operation_id.expires_at_unix_seconds()}))
    }).await
}

async fn mutate_collection_group(
    s: &Arc<Service>, key: String, id: String, mutation: GroupMutation,
) -> Result<anyseek::record::GroupReceipt, Error> {
    let gate = s.write_gate.clone().read_owned().await;
    let partition = s.record(&key, &id).await?;
    #[cfg(feature = "fault-injection")]
    let pause_collection = id.clone();
    let result = s.catalog.authorized_generation(key, id, partition.generation, move |_| async move {
        let _gate = gate;
        #[cfg(feature = "fault-injection")]
        pause_authorized_for_test(&pause_collection).await?;
        partition.mutate_group(mutation).await
    }).await?;
    result.map_err(Into::into)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupVersionRequest { group_id: String }
async fn group_version(
    State(s): State<Arc<Service>>, headers: HeaderMap, Path(id): Path<String>,
    Query(request): Query<GroupVersionRequest>,
) -> Result<Response, Error> {
    let key = s.authenticate(&headers).await?;
    let partition = s.record(&key, &id).await?;
    let data = partition.output_permit()?;
    let result = s.catalog.authorized_generation(key, id, partition.generation, move |_| async move {
        partition.group_version(&request.group_id).await.map(|version| version.map(|group_version|
            json!({"group_id":request.group_id,"group_version":group_version})))
    }).await?;
    protected_data(result.map_err(Error::from).and_then(|value|value.ok_or_else(not_found)),Some(data))
}

const GROUP_READ_PATH: &str = "/api/v1/index/{id}/group/read";

async fn read_groups(
    State(service): State<Arc<Service>>,
    headers: HeaderMap,
    Path(collection): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    let tenant = service.authenticate(&headers).await?;
    let request = parse(&bytes)?;
    let deadline = REQUEST_DEADLINE.with(|deadline| *deadline);
    let (result, output) = read_collection_groups(&service, tenant, collection, request, deadline).await?;
    encode_data_response(Ok(result), Some(TransportData::Query(Arc::new(output))))
}

async fn read_collection_groups(
    service: &Arc<Service>,
    tenant: String,
    collection: String,
    request: GroupRead,
    deadline: tokio::time::Instant,
) -> Result<(GroupReadResult, QueryOutput), Error> {
    let partition = service.record(&tenant, &collection).await?;
    let catalog = service.catalog.frame_generation(&tenant, &collection, partition.generation)?;
    let (result, record) = service.catalog.authorized_generation(
        tenant, collection, partition.generation, move |_| async move {
            let (result, record) = partition.read_groups_with_output(request, deadline).await?;
            Ok::<_, RecordError>((result, record.with_residency(partition.residency.clone())))
        },
    ).await??;
    Ok((result, QueryOutput { record, catalog, deadline }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchRequest {
    writes: Vec<RecordWrite>,
}
async fn batch(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    // Null is a deliberate deletion. Missing document is never interpreted as one.
    let value: Value = parse(&bytes)?;
    if !value
        .get("writes")
        .and_then(Value::as_array)
        .is_some_and(|rows| {
            rows.iter()
                .all(|r| r.as_object().is_some_and(|o| o.contains_key("document") || o.get("vector_patch").is_some_and(Value::is_object)))
        })
    {
        return Err(bad("every write must contain explicit document or vector_patch"));
    }
    let request: BatchRequest = serde_json::from_value(value).map_err(bad)?;
    if request.writes.is_empty() || request.writes.len() > 100 {
        return Err(bad("batch requires 1..100 independent writes"));
    }
    let key = s.authenticate(&headers).await?;
    let gate = s.write_gate.clone().read_owned().await;
    let p = s.record(&key, &id).await?;
    #[cfg(feature = "fault-injection")]
    let pause_collection = id.clone();
    let result = s.catalog.authorized_generation(key, id, p.generation, move |_| async move {
        let _gate = gate;
        #[cfg(feature = "fault-injection")]
        pause_authorized_for_test(&pause_collection).await?;
        let operations: Vec<_> = request.writes.iter().map(|write| write.operation_id.clone()).collect();
        let items = match p.write_independent_batch(request.writes).await {
            Ok(items) => items,
            // No per-item scope is available for admission or owner failure.
            Err(error) => operations.iter().map(|_| IndependentItem::Failed(error.clone())).collect(),
        };
        let rows: Vec<_> = operations.into_iter().zip(items).map(|(operation_id, item)| match item {
            IndependentItem::Applied(receipt) => json!({"operation_id":operation_id,"receipt":receipt,"code":"applied","expires_at":operation_id.expires_at_unix_seconds()}),
            IndependentItem::Failed(error) => {
                let error = Error::from(error);
                json!({"operation_id":operation_id,"code":error.1,"message":error.2,"status":error.0.as_u16()})
            }
            IndependentItem::NotAttempted => json!({"operation_id":operation_id,"code":"not_attempted"}),
        }).collect();
        Ok::<_, RecordError>(json!({"atomic":false,"results":rows}))
    }).await?;
    response(result.map_err(Error::from)?)
}
#[derive(Deserialize)]
#[serde(tag = "select", rename_all = "snake_case", deny_unknown_fields)]
enum DeleteSelection {
    All,
    Ids { record_ids: Vec<String> },
    Query { query: SearchRequestObject },
}
async fn deletion_plan(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    let selection: DeleteSelection = parse(&bytes)?;
    let default_nprobe = s.default_nprobe;
    let key = s.authenticate(&headers).await?;
    let p = s.record(&key, &id).await?;
    let data = p.output_permit()?;
    let result = s.catalog.authorized_generation(key, id, p.generation, move |entry| async move {
        let (seq, records) = match selection {
            DeleteSelection::Query { query } => {
                if query.query_vector.is_some() || query.similarity_threshold.is_some() || query.query_string.trim().is_empty() {
                    return Err(bad("query deletion requires nonempty lexical text; use explicit all selection to clear"));
                }
                // Deletion selects every match, never the caller's display page or ANN sample.
                query.search_mode(default_nprobe).map_err(bad)?;
                let result = p.query(RecordQuery { temporal:query.temporal.clone(), text:query.query_string.clone(), vector:None, mode:anyseek::search::SearchMode::Lexical,
                    query_type:query.query_type(), offset:0, length:entry.config.max_candidates, result_type:anyseek::search::ResultType::TopkCount,
                    fields:query.field_filter, filters:query.facet_filter, sort:vec![] }).await?;
                if result.hits.len() != result.count_total { return Err(bad("deletion selection exceeds candidate budget")); }
                (result.visible_seq, result.hits.into_iter().map(|hit| (hit.record.record_id.clone(), hit.record.version)).collect::<Vec<_>>())
            }
            selection => {
                let mut page = p.page(None, entry.config.max_candidates).await?;
                if page.next.is_some() { return Err(bad("deletion selection exceeds candidate budget")); }
                if let DeleteSelection::Ids { record_ids } = selection {
                    if record_ids.len() > entry.config.max_candidates { return Err(bad("identity selection exceeds budget")); }
                    page.records.retain(|record| record_ids.contains(&record.record_id));
                }
                (page.visible_seq, page.records.into_iter().map(|r| (r.record_id, r.version)).collect())
            }
        };
        let targets: Vec<_> = records.into_iter().map(|(id, version)| json!({"record_id":id,"expected":{"Match":version},"document":null})).collect();
        Ok::<_,Error>(json!({"visible_seq":seq,"targets":targets,"atomic":false,"instruction":"Persist targets with one original operation_id each before executing /batch; retries must reuse the saved requests, never regenerate the selection."}))
    }).await?;
    protected_data(result, Some(data))
}

async fn operation(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path((id, epoch, nonce)): Path<(String, u64, String)>,
) -> Result<Response, Error> {
    let key = s.authenticate(&headers).await?;
    let p = s.record(&key, &id).await?;
    let data = DataOutputPermit::residency_only(p.residency.clone());
    let operation_id = OperationId { epoch, nonce };
    let lookup = operation_id.clone();
    let result = s
        .catalog
        .authorized_generation(key, id, p.generation, move |_| async move { p.operation(&lookup).await })
        .await?;
    protected_data(result.map(|receipt|json!({"operation_id":operation_id,"receipt":receipt,"expires_at":operation_id.expires_at_unix_seconds(),"absence_proves_failure":false})).map_err(Into::into), Some(data))
}
async fn catalog_operation(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path((epoch, nonce)): Path<(u64, String)>,
) -> Result<Response, Error> {
    s.admin(&headers).await?;
    let id = OperationId { epoch, nonce };
    let namespace = match AUTHENTICATED.try_with(Clone::clone) {
        Ok(namespace) => namespace,
        Err(_) => s.authenticate_credentials(&headers).await?,
    };
    let result = s.catalog.operation_for(&namespace, &id).await?;
    response(
        json!({"receipt":result,"absence_proves_failure":false}),
    )
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupRequest {
    operation_id: OperationId,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct S3BackupMarker {
    backup_id: String,
    collection_id: String,
    partition_id: String,
    config: RecordConfig,
    visible_seq: u64,
    bundle_json: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RestoreRequest {
    operation_id: OperationId,
    collection_id: String,
    backup_id: String,
}
fn validate_backup_id(id: &str) -> Result<(), Error> {
    if id.len() != 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(bad("invalid backup ID"));
    }
    Ok(())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceRestoreRequest {
    operation_id: OperationId,
    backup_id: String,
}
fn service_budget(parent: &FsPath, prefix: &str, target: &FsPath) -> Result<(), Error> {
    if target.exists()
        || target
            .with_file_name(format!(
                ".{}.staging",
                target.file_name().unwrap().to_string_lossy()
            ))
            .exists()
    {
        return Ok(());
    }
    let count = std::fs::read_dir(parent)
        .map_err(storage)?
        .try_fold(0usize, |n, e| {
            let e = e?;
            let name = e.file_name().to_string_lossy().into_owned();
            Ok::<_, std::io::Error>(
                n + usize::from(
                    name.starts_with(prefix) || name.starts_with(&format!(".{prefix}")),
                ),
            )
        })
        .map_err(storage)?;
    if count >= 4 {
        return Err(bad(
            "service snapshot/root limit (4) reached; no automatic eviction",
        ));
    }
    Ok(())
}
async fn service_backup(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Result<Response, Error> {
    let request: BackupRequest = parse(&bytes)?;
    control_id(&request.operation_id)?;
    let admission = s.admit_control(&headers, true).await?;
    owned(async move {
        let _admission=admission;let _control=s.control.lock().await;
        let _writes = s.write_gate.write().await;
        s.admin(&headers).await?;
        s.catalog.operation(&request.operation_id).await?; // epoch admission, never infer absence = failure
        let id=verifier(&serde_json::to_vec(&("service-backup",&request.operation_id)).map_err(bad)?);
        let target=s.root.join(format!("service-backup-{id}"));
        service_budget(&s.root,"service-backup-",&target)?;
        if let Some(receipt)=Catalog::completed_service_backup(&target)? {
            if receipt.identity!=id {return Err(bad("backup request identity reused"));}
            return response(json!({"backup_id":id,"snapshot":receipt,"operation_id":request.operation_id,"scope":"catalog, all retained collections and live collection backups; no recursive service archives"}));
        }
        #[cfg(test)]
        s.cold.test.backup_waiters.increment();
        let _opens = s.cold.disk.write().await;
        let records=s.records.snapshot().ok_or(RecordError::RecoveryRequired)?;
        #[cfg(test)]
        s.cold.test.backup_snapshot.wait().await;
        let temporary=s.root.join(format!(".s3-service-export-{:032x}",rand::random::<u128>()));
        let result=async {
        let mut archives=BTreeMap::new();
        if std::env::var("ANYSEEK_STORAGE_BACKEND").as_deref()==Ok("s3") {
            std::fs::create_dir(&temporary).map_err(storage)?;
            let retired=s.catalog.retired_backups().await?;
            let entries=s.catalog.collections().await?;
            let restored=Catalog::completed_service_restore(&s.root)?;
            // Deleted/sealed collections are retained archive inputs too. Their
            // local directories may have been evicted; never open an S3 cache as
            // a standalone journal or silently omit its authoritative state.
            for entry in &entries {
                let path=s.root.join(&entry.directory());
                if entry.reclaiming || records.contains_key(&entry.scope()) || (!entry.initialized && !path.exists()) {continue;}
                let config=s.s3_record_config(entry)?.ok_or_else(||storage("S3 configuration missing"))?;
                let p=if let Some(proof)=restored.as_ref().filter(|r|r.record_seqs.contains_key(&entry.scope())) {
                    RecordPartition::adopt_s3_snapshot(&path,entry.config.clone(),config,&proof.identity).await?
                } else {RecordPartition::open_s3(&path,entry.config.clone(),config).await?};
                entry.prepare_parent(&temporary)?;
                let destination=temporary.join(entry.directory());
                p.checkpoint(&destination).await?;
                drop(p);
                archives.insert(entry.directory(),destination);
            }
            for row in std::fs::read_dir(&s.root).map_err(storage)? {
                let row=row.map_err(storage)?;
                let name=row.file_name().to_string_lossy().into_owned();
                let Some(backup_id)=name.strip_prefix("backup-") else{continue};
                if validate_backup_id(backup_id).is_err() || retired.iter().any(|id|id==backup_id) {continue;}
                let marker_path=row.path().join("s3-backup.json");
                if !marker_path.exists(){continue;}
                let marker:S3BackupMarker=serde_json::from_slice(&std::fs::read(marker_path).map_err(storage)?).map_err(storage)?;
                let entry=entries.iter().find(|e|s.s3_record_config(e).ok().flatten().is_some_and(|c|c.partition_id==marker.partition_id)).ok_or_else(||storage("backup collection missing"))?;
                let mut config=s.s3_record_config(entry)?.ok_or_else(||storage("S3 configuration missing"))?;
                config.authority_path=temporary.join(format!("{backup_id}.sqlite"));
                let destination=temporary.join(backup_id);
                RecordPartition::materialize_s3_backup_archive(&destination,marker.config,config,&marker.bundle_json).await?;
                archives.insert(name,destination);
            }
        }
        s.catalog.backup_service_with_archives(s.root.clone(),target,id.clone(),records,archives).await.map_err(Error::from)
        }.await;
        if temporary.exists(){let _=std::fs::remove_dir_all(&temporary);}
        let receipt=result?;
        response(json!({"backup_id":id,"snapshot":receipt,"operation_id":request.operation_id,"scope":"catalog, all retained collections and live collection backups; no recursive service archives"}))
    }).await
}
async fn service_restore(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Result<Response, Error> {
    let request: ServiceRestoreRequest = parse(&bytes)?;
    control_id(&request.operation_id)?;
    validate_backup_id(&request.backup_id)?;
    let admission = s.admit_control(&headers, true).await?;
    owned(async move {
        let _admission=admission;let _control=s.control.lock().await;
        let _writes = s.write_gate.write().await;
        s.admin(&headers).await?;s.catalog.operation(&request.operation_id).await?;
        let id=verifier(&serde_json::to_vec(&("service-restore",&request.operation_id)).map_err(bad)?);
        let parent=s.root.parent().ok_or_else(||bad("missing service parent"))?;
        let name=format!("restored-service-{id}");let target=parent.join(&name);
        service_budget(parent,"restored-service-",&target)?;
        if let Some(receipt)=Catalog::completed_service_restore(&target)? {
            if receipt.identity!=id || receipt.restored_from.as_ref()!=Some(&request.backup_id){return Err(bad("restore request identity reused"));}
            return response(json!({"snapshot":receipt,"target_root":target,"authorization":"service credential from target configuration; historical control operations rejected","started":false}));
        }

        let guard=std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(parent.join(format!(".seekpower-service-{name}.lock"))).map_err(storage)?;
        guard.try_lock().map_err(storage)?;
        let receipt=Catalog::restore_service(s.root.join(format!("service-backup-{}",request.backup_id)),target.clone(),id).await?;
        response(json!({"snapshot":receipt,"target_root":target,"authorization":"service credential from target configuration; historical control operations rejected","started":false}))
    }).await
}
async fn create_s3_backup_pointer(
    partition: &RecordPartition,
    path: &FsPath,
    root: &FsPath,
    backup_id: &str,
    collection_id: &str,
    config: &RecordConfig,
) -> Result<u64, Error> {
    if path.join("s3-backup.json").exists() {
        let marker: S3BackupMarker = serde_json::from_slice(
            &std::fs::read(path.join("s3-backup.json")).map_err(storage)?
        ).map_err(storage)?;
        if marker.backup_id != backup_id || marker.collection_id != collection_id {
            return Err(bad("S3 backup marker identity mismatch"));
        }
        return Ok(marker.visible_seq);
    }
    let count = std::fs::read_dir(root).map_err(storage)?.try_fold(0usize, |count, row| {
        let row = row?;
        Ok::<_,std::io::Error>(count + usize::from(row.file_name().to_string_lossy().starts_with("backup-")))
    }).map_err(storage)?;
    // An interrupted pointer already owns its slot. Counting it again would
    // strand the original accepted backup exactly at the 32-pointer boundary.
    if count >= 32 && !path.exists() { return Err(bad("local backup pointer budget exhausted (32)")); }
    let now_ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64).unwrap_or(0);
    let (bundle_json, visible_seq, partition_id) = partition.create_s3_backup(
        backup_id, now_ms, 256 * 1024 * 1024,
    ).await?;
    std::fs::create_dir_all(path).map_err(storage)?;
    if std::fs::symlink_metadata(path).map_err(storage)?.file_type().is_symlink() || path.join("owner").exists() {
        return Err(storage("backup pointer path is not an isolated metadata directory"));
    }
    for row in std::fs::read_dir(path).map_err(storage)? {
        let row=row.map_err(storage)?;
        let name=row.file_name().to_string_lossy().into_owned();
        if name.strip_prefix(".marker-").is_some_and(|id|id.len()==32 && id.bytes().all(|b|b.is_ascii_hexdigit()))
            && row.file_type().map_err(storage)?.is_file() {
            std::fs::remove_file(row.path()).map_err(storage)?;
        }
    }
    #[cfg(feature="fault-injection")]
    if std::env::var("ANYSEEK_BACKUP_POINTER_FAULT").as_deref()==Ok("after_directory") {std::process::exit(94);}
    let marker = S3BackupMarker {
        backup_id: backup_id.to_owned(),
        collection_id: collection_id.to_owned(),
        partition_id,
        config: config.clone(),
        visible_seq,
        bundle_json,
    };
    let temporary=path.join(format!(".marker-{:032x}",rand::random::<u128>()));
    {
        use std::io::Write;
        let mut file=std::fs::OpenOptions::new().write(true).create_new(true).open(&temporary).map_err(storage)?;
        file.write_all(&serde_json::to_vec(&marker).map_err(bad)?).map_err(storage)?;
        file.sync_all().map_err(storage)?;
    }
    #[cfg(feature="fault-injection")]
    if std::env::var("ANYSEEK_BACKUP_POINTER_FAULT").as_deref()==Ok("after_marker_sync") {std::process::exit(94);}
    std::fs::rename(&temporary,path.join("s3-backup.json")).map_err(storage)?;
    #[cfg(unix)] {
        std::fs::File::open(path).and_then(|f|f.sync_all()).map_err(storage)?;
        std::fs::File::open(root).and_then(|f|f.sync_all()).map_err(storage)?;
    }
    Ok(visible_seq)
}

async fn backup(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    let request: BackupRequest = parse(&bytes)?;
    control_id(&request.operation_id)?;
    let admission = s.admit_control(&headers, false).await?;
    owned(async move {
        let _admission = admission;
        let _control = s.control.lock().await;
        let _writes = s.write_gate.write().await;
        let key = s.authenticate(&headers).await?;
        let p = s.record(&key, &id).await?;
        let identity = serde_json::to_vec(&(key.clone(),id.clone(),p.generation, &request.operation_id)).map_err(bad)?;
        let backup_id = verifier(&identity);
        if s.catalog.retired_backups().await?.contains(&backup_id) {
            return Err(Error(StatusCode::GONE,"backup_retired","backup identity was permanently retired".into()));
        }
        s.catalog.execute(CatalogRequest{
            operation_id:internal_id(format!("sys:backup:{backup_id}")),
            command:CatalogCommand::RegisterBackup{tenant_id:key.clone(),collection_id:id.clone(),backup_id:backup_id.clone()},
        }).await?;
        let path = s.root.join(format!("backup-{backup_id}"));
        let root = s.root.clone();
        let oid = request.operation_id.clone();
        let collection_id = id.clone();
        let s3_mode = std::env::var("ANYSEEK_STORAGE_BACKEND").as_deref() == Ok("s3");
        let result = s.catalog.authorized_generation(key, id, p.generation, move |entry| async move {
            p.operation(&oid).await?;
            let seq = if s3_mode {
                create_s3_backup_pointer(&p, &path, &root, &backup_id, &collection_id, &entry.config).await?
            } else {
                RecordPartition::resume_initialization(&path, entry.config.max_journal_bytes).await?;
                if path.exists() {
                    let existing = RecordPartition::open(&path, entry.config.max_journal_bytes).await?;
                    existing.statistics().await?.visible_seq
                } else {
                    let count = std::fs::read_dir(&root).map_err(storage)?.try_fold(0usize, |count, row| {
                        let row = row?;
                        Ok::<_,std::io::Error>(count + usize::from(row.file_name().to_string_lossy().starts_with("backup-")))
                    }).map_err(storage)?;
                    if count >= 32 { return Err(bad("local backup budget exhausted (32); export/retirement tooling is pending")); }
                    p.checkpoint(&path).await?
                }
            };
            Ok::<_,Error>(json!({"backup_id":backup_id,"visible_seq":seq,"operation_id":request.operation_id,"expires_at":request.operation_id.expires_at_unix_seconds(),"scope":"collection data/configuration/versions/operation receipts; credentials are not restored"}))
        }).await?;
        protected(result)
    }).await
}
async fn list_backups(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    s.admin(&headers).await?;
    let _control = s.control.lock().await;
        let _writes = s.write_gate.write().await;
    s.admin(&headers).await?;
    let retired = s.catalog.retired_backups().await?;
    let mut ids = retired
        .iter()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    for entry in std::fs::read_dir(&s.root).map_err(storage)? {
        let entry = entry.map_err(storage)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(id) = name.strip_prefix("backup-") {
            if validate_backup_id(id).is_ok() {
                ids.insert(id.to_owned());
            }
        }
    }
    response(ids.into_iter().map(|id|json!({"backup_id":id,"retired":retired.contains(&id),"on_disk":s.root.join(format!("backup-{id}")).exists()})).collect::<Vec<_>>())
}
// Catalog retirement has already fenced restores/readers before this helper.
// A pointer is metadata, not a PartitionJournal; absent/partial pointer directories
// must also be resumable after an interrupted backup or retirement.
async fn cleanup_retired_backup(root:&FsPath,id:&str)->Result<(),String> {
    let path=root.join(format!("backup-{id}"));
    if !path.exists() {return Ok(());}
    let marker_path=path.join("s3-backup.json");
    let pointer=marker_path.exists() || (!path.join("owner").exists()
        && std::env::var("ANYSEEK_STORAGE_BACKEND").as_deref()==Ok("s3"));
    if !pointer {return RecordPartition::retire_snapshot(&path).await.map_err(|e|e.to_string());}
    let marker=if marker_path.exists(){
        let marker:S3BackupMarker=serde_json::from_slice(&std::fs::read(marker_path).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
        if marker.backup_id!=id {return Err("backup marker mismatch".into());}
        Some(marker)
    }else{None};
    let authorities=vec![root.join("metadata.sqlite")];
    for authority in &authorities {
        RecordPartition::retire_s3_backup(authority,id).await.map_err(|e|e.to_string())?;
    }
    if let Some(marker)=marker {for authority in &authorities {
        RecordPartition::delete_s3_backup_metadata(authority,&marker.bundle_json).await.map_err(|e|e.to_string())?;
    }}
    std::fs::remove_dir_all(path).map_err(|e|e.to_string())?;
    #[cfg(unix)]std::fs::File::open(root).and_then(|f|f.sync_all()).map_err(|e|e.to_string())?;
    Ok(())
}

async fn retire_backup(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    validate_backup_id(&id)?;
    let request: BackupRequest = parse(&bytes)?;
    control_id(&request.operation_id)?;
    let admission = s.admit_control(&headers, true).await?;
    owned(async move {
        let _admission=admission;
        let _control=s.control.lock().await;
        let _writes = s.write_gate.write().await;
        s.admin(&headers).await?;
        let receipt=s.catalog.execute(CatalogRequest { operation_id:request.operation_id, command:CatalogCommand::RetireBackup { backup_id:id.clone() } }).await?;
        let cleanup=cleanup_retired_backup(&s.root,&id).await;
        response(json!({"receipt":receipt,"backup_id":id,"retired":true,"cleanup_pending":cleanup.is_err(),"cleanup_error":cleanup.err()}))
    }).await
}

async fn restore(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Result<Response, Error> {
    let request: RestoreRequest = parse(&bytes)?;
    control_id(&request.operation_id)?;
    validate_backup_id(&request.backup_id)?;
    let admission = s.admit_control(&headers, false).await?;
    owned(async move {
        let _admission = admission;
        let _control = s.control.lock().await;
        let _writes = s.write_gate.write().await;
        let key = s.authenticate(&headers).await?;
        s.catalog.require_backup(&key,&request.backup_id).await?;
        let existing = s.catalog.collections().await?.into_iter().find(|e| e.tenant_id==key && e.collection_id==request.collection_id && !e.deleted);
        let s3_mode = std::env::var("ANYSEEK_STORAGE_BACKEND").as_deref() == Ok("s3");
        let config = if let Some(entry) = existing {
            if entry.tenant_id!=key || entry.restore_from.as_ref()!=Some(&request.backup_id) { return Err(bad("collection identity belongs to another creation intent")); }
            entry.config
        } else {
            if s.catalog.retired_backups().await?.contains(&request.backup_id) { return Err(Error(StatusCode::GONE,"backup_retired","backup identity was retired".into())); }
            if s3_mode && s.root.join(format!("backup-{}",request.backup_id)).join("s3-backup.json").exists() {
                let marker: S3BackupMarker = serde_json::from_slice(
                    &std::fs::read(s.root.join(format!("backup-{}",request.backup_id)).join("s3-backup.json")).map_err(storage)?
                ).map_err(storage)?;
                if marker.backup_id != request.backup_id {
                    return Err(bad("S3 backup marker identity mismatch"));
                }
                marker.config
            } else {
                let backup = RecordPartition::open(&s.root.join(format!("backup-{}",request.backup_id)),256*1024*1024).await?;
                let config = backup.configuration().await?;
                drop(backup);
                config
            }
        };
        let operation_id = request.operation_id.clone();
        let id = request.collection_id;
        let receipt = s.catalog.execute(CatalogRequest { operation_id:request.operation_id, command:CatalogCommand::PrepareRestore {
            collection_id:id.clone(), tenant_id:key.clone(), config, backup_id:request.backup_id,
        }}).await?;
        let entry = s.catalog.collections().await?.into_iter().find(|e|e.tenant_id==key && e.collection_id==id && e.generation==receipt.seq).ok_or_else(not_found)?;
        if entry.deleted { return Err(bad("restored collection has since been deleted")); }
        s.finish_collection(entry).await?;
        response(json!({"collection_id":id,"operation_id":operation_id,"expires_at":operation_id.expires_at_unix_seconds()}))
    }).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteCollectionRequest {
    operation_id: OperationId,
}
async fn delete_collection(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    let request: DeleteCollectionRequest = parse(&bytes)?;
    control_id(&request.operation_id)?;
    let admission = s.admit_control(&headers, false).await?;
    owned(async move {
        let _admission = admission;
        // Keep deletion ordered with multi-phase restore workflows.
        // Receipt lookups retain an independent control lane.
        let _control = s.control.lock().await;
        let _writes = s.write_gate.write().await;
        let key = s.authenticate(&headers).await?;
        let receipt = s
            .catalog
            .execute(CatalogRequest {
                operation_id: request.operation_id,
                command: CatalogCommand::DeleteCollection {
                    tenant_id: key.clone(),
                    collection_id: id.clone(),
                },
            })
            .await?;
        // No physical deletion while mmap owners may remain. The durable catalog
        // tombstone prevents serving or reopening this identity after a restart.
        let deleted = s.catalog.collections().await?.into_iter()
            .filter(|e| e.tenant_id == key && e.collection_id == id && e.generation < receipt.seq && e.deleted)
            .map(|e| e.scope()).collect::<Vec<_>>();
        for scope in deleted { s.records.remove(&scope); }
        response(
            json!({"receipt":receipt,"deleted":true,"physical_reclamation":"pending"}),
        )
    })
    .await
}

async fn checkpoint(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, Error> {
    let key = s.authenticate(&headers).await?;
    let p = s.record(&key, &id).await?;
    let current = p.clone();
    let result = s
        .catalog
        .authorized_generation(key, id, p.generation, move |_| async move {
            p.start_index_committed(std::time::Duration::from_secs(30))
        })
        .await?;
    // Lifecycle coordination protects admission. Waiting outside the catalog
    // guard permits foreground writes during build.
    let result = match result { Ok(job) => job.finish().await, Err(error) => Err(error) };
    let result = match result {
        Ok(indexed_seq) => current.statistics().await.map(|statistics|
            json!({"visible_seq":statistics.visible_seq,"indexed_seq":indexed_seq})),
        Err(error) => Err(error),
    };
    protected(result.map_err(Into::into))
}

#[derive(Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
struct EventTimeCheckpointRequest {
    tenant_id: String,
    collection_id: String,
}

#[derive(Default)]
enum CheckpointAdmission {
    #[default]
    Waiting,
    Accepted,
    Closed,
}

type ProjectionAdmission = Arc<std::sync::Mutex<CheckpointAdmission>>;

#[derive(Default)]
struct ProjectionCheckpointWait(ProjectionAdmission);

impl ProjectionCheckpointWait {
    // Admission and waiter exit serialize around the synchronous try-start.
    // Catalog authorization owns its task and can outlive a dropped waiter.
    fn stop_waiting(&self) -> bool {
        let Ok(mut admission) = self.0.lock() else { return true; };
        if matches!(*admission, CheckpointAdmission::Accepted) {
            return true;
        }
        *admission = CheckpointAdmission::Closed;
        false
    }

    fn timeout_error(&self) -> Error {
        if self.stop_waiting() {
            Error(StatusCode::SERVICE_UNAVAILABLE, "outcome_unknown",
                "The wait ended after checkpoint admission.".into())
        } else {
            Error(StatusCode::TOO_MANY_REQUESTS, "busy",
                "The wait ended before checkpoint admission.".into())
        }
    }
}

impl Drop for ProjectionCheckpointWait {
    fn drop(&mut self) {
        self.stop_waiting();
    }
}

fn event_time_checkpoint_guidance(code: &str) -> Option<&'static str> {
    match code {
        "busy" => Some("Query the current event-time projection before explicitly requesting a new build."),
        "outcome_unknown" => Some("The build may continue. Query the current event-time projection first. A successful query can read a previous projection and does not confirm this refresh. A new explicit call requests a separate build."),
        _ => None,
    }
}

fn event_time_checkpoint_error(mut error: Error) -> Error {
    if let Some(guidance) = event_time_checkpoint_guidance(error.1) {
        error.2.push(' ');
        error.2.push_str(guidance);
    }
    error
}

async fn event_time_checkpoint(
    State(s): State<Arc<Service>>,
    Extension(admission): Extension<ProjectionAdmission>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Result<Response, Error> {
    s.admin(&headers).await?;
    let request: EventTimeCheckpointRequest = parse(&bytes)?;
    let deadline = REQUEST_DEADLINE.with(|deadline| *deadline);
    let (seq, pin) = build_event_time_collection(&s, request.tenant_id, request.collection_id, deadline, admission)
        .await.map_err(event_time_checkpoint_error)?;
    protected_data(Ok(json!({"indexed_seq":seq})), Some(DataOutputPermit::residency_only(pin)))
}

async fn build_event_time_collection(
    s: &Arc<Service>, tenant: String, id: String, deadline: tokio::time::Instant,
    admission: ProjectionAdmission,
) -> Result<(u64, ResidencyPin), Error> {
    build_projection_collection(s, tenant, id, deadline, admission, RecordPartition::start_event_time_checkpoint).await
}

async fn build_projection_collection(
    s: &Arc<Service>, tenant: String, id: String, deadline: tokio::time::Instant,
    admission: ProjectionAdmission,
    start: fn(&RecordPartition, std::time::Duration) -> Result<anyseek::record::IndexJob, RecordError>,
) -> Result<(u64, ResidencyPin), Error> {
    anyseek::catalog::validate_tenant(&tenant)?;
    anyseek::catalog::validate_name(&id)?;
    let p = s.record(&tenant, &id).await?;
    let generation = p.generation;
    let partition = p.clone();
    #[cfg(test)]
    let service = s.clone();
    let job = s.catalog.authorized_generation(tenant.clone(), id.clone(), generation, move |_| async move {
        #[cfg(test)]
        service.cold.test.event_time_admission.wait().await;
        let mut admission = admission.lock().map_err(|_| RecordError::OutcomeUnknown("checkpoint admission interrupted".into()))?;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if !matches!(*admission, CheckpointAdmission::Waiting) || remaining.is_zero() {
            return Err(RecordError::Busy);
        }
        let job = start(&partition, remaining)?;
        *admission = CheckpointAdmission::Accepted;
        Ok(job)
    }).await??;
    let seq = job.finish().await?;
    let seq = s.catalog.authorized_generation(tenant, id, generation, move |_| async move { seq }).await?;
    Ok((seq, p.residency))
}

async fn event_time_query(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    let request = parse::<EventTimeRequest>(&bytes)?;
    let tenant = s.authenticate(&headers).await?;
    let deadline = REQUEST_DEADLINE.with(|deadline| *deadline);
    let (result, data) = query_event_time_collection(&s, tenant, id, request, deadline).await?;
    protected_after_publication(result, data).await
}

async fn query_event_time_collection(
    s: &Arc<Service>, tenant: String, id: String, request: EventTimeRequest,
    deadline: tokio::time::Instant,
) -> Result<(Result<EventTimeResult, Error>, DataOutputPermit), Error> {
    let p = s.record(&tenant, &id).await?;
    let data = p.output_permit_after_publication().await?;
    let result = s.catalog.authorized_generation(tenant, id, p.generation, move |entry| async move {
        let fields = stored_fields(&entry, &request.fields);
        p.query_event_time(request.temporal, request.facet_filter, fields, request.length, deadline)
            .await.map_err(Error::from)
    }).await?;
    let data = match &result {
        Ok(output) => data.with_time_fence(output.delivery_time.clone()),
        Err(_) => data,
    };
    #[cfg(test)]
    if result.is_ok() { pause_event_read_handoff(s, deadline).await; }
    Ok((result, data))
}

fn stored_fields(entry: &CollectionEntry, requested: &[String]) -> Vec<String> {
    entry.config.schema.iter()
        .filter(|field| field.store && (requested.is_empty() || requested.contains(&field.field)))
        .map(|field| field.field.clone()).collect()
}

#[derive(Deserialize)]
struct QueryDispatch<'a> {
    #[serde(borrow)]
    recall: Option<&'a serde_json::value::RawValue>,
    #[serde(borrow)]
    query: Option<&'a serde_json::value::RawValue>,
    #[serde(borrow)]
    nprobe: Option<&'a serde_json::value::RawValue>,
}

#[derive(Deserialize)]
struct MixedRecallDispatch<'a> {
    #[serde(borrow)]
    entity: Option<&'a serde_json::value::RawValue>,
}

enum MixedTimeRequest {
    Vector(TimeVectorRequest),
    Text(TimeTextRequest),
    Ann(TimeAnnRequest),
    Entity(TimeEntityRequest),
}

async fn query(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    bytes: Bytes,
) -> Result<Response, Error> {
    let dispatch: QueryDispatch<'_> = serde_json::from_slice(&bytes).map_err(bad)?;
    if let Some(recall) = dispatch.recall {
        let recall: MixedRecallDispatch<'_> = serde_json::from_str(recall.get()).map_err(bad)?;
        let request = if recall.entity.is_some() {
            MixedTimeRequest::Entity(parse(&bytes)?)
        } else if dispatch.nprobe.is_some() {
            MixedTimeRequest::Ann(parse(&bytes)?)
        } else if dispatch.query.is_some() {
            MixedTimeRequest::Text(parse(&bytes)?)
        } else {
            MixedTimeRequest::Vector(parse(&bytes)?)
        };
        let tenant = s.authenticate(&headers).await?;
        let _ = EVENT_TIME_READ.try_with(|read| read.store(true, std::sync::atomic::Ordering::Release));
        let deadline = REQUEST_DEADLINE.with(|deadline| *deadline);
        let (result, data) = query_mixed_time_collection(&s, tenant, id, request, deadline).await?;
        let response = encode_data_response(result, Some(data))?;
        let data = transport_data(&response);
        return deliver_after_publication(data.as_ref(), || response).await;
    }
    let request_id = diagnostics::REQUEST_ID.try_with(Clone::clone).unwrap_or_else(|_| diagnostics::new_id());
    let request: SearchRequestObject = parse(&bytes)?;
    let key = s.authenticate(&headers).await?;
    let deadline = REQUEST_DEADLINE.with(|deadline| *deadline);
    let (result, data) = query_collection(&s, key, id, request, request_id, deadline).await?;
    // The delivery middleware rechecks the permit before returning headers.
    encode_data_response(result, Some(TransportData::Query(Arc::new(data))))
}

async fn query_mixed_time_collection(
    s: &Arc<Service>,
    tenant: String,
    id: String,
    request: MixedTimeRequest,
    deadline: tokio::time::Instant,
) -> Result<(Result<TimeVectorResult, Error>, TransportData), Error> {
    let p = s.record(&tenant, &id).await?;
    let publication = p.output_permit_after_publication();
    #[cfg(test)]
    let publication = event_time_tests::observe_publication_wait(publication);
    let data = publication.await?;
    let generation = p.generation;
    let entity_delivery = matches!(&request, MixedTimeRequest::Entity(_))
        .then(|| (tenant.clone(), id.clone(), p.residency.clone()));
    let mut result = s.catalog.authorized_generation(tenant, id, generation, move |entry| async move {
        match request {
            MixedTimeRequest::Vector(request) => {
                if !request.all || request.count {
                    return Err(bad("time and vector recall requires all=true and count=false"));
                }
                let vector = anyseek::vector::parse_external_embedding(&request.query_vector, &entry.config.index.inference)
                    .map_err(bad)?;
                let fields = stored_fields(&entry, &request.fields);
                let query = TimeVectorQuery { window: request.recall.time, temporal: request.temporal,
                    vector, facets: request.facet_filter, fields, offset: request.offset, length: request.length };
                p.query_time_vector(query, deadline).await.map_err(Error::from)
            }
            MixedTimeRequest::Text(request) => {
                if request.count || request.all != request.query_vector.as_ref().map(|_| true) {
                    return Err(bad("mixed text recall requires count=false and all=true only with a query_vector"));
                }
                let vector = request.query_vector.as_ref().map(|vector|
                    anyseek::vector::parse_external_embedding(vector, &entry.config.index.inference))
                    .transpose().map_err(bad)?.map(|vector| (vector, AnnMode::All));
                let fields = stored_fields(&entry, &request.fields);
                let query = TimeMixedQuery { window: request.recall.time,
                    temporal: request.temporal, lexical: Some(request.query_string), vector, entity: None,
                    facets: request.facet_filter, fields, offset: request.offset,
                    length: request.length, rrf: request.rrf };
                p.query_time_mixed(query, deadline).await.map_err(Error::from)
            }
            MixedTimeRequest::Ann(request) => {
                if request.count || !(1..=MAX_MIXED_NPROBE).contains(&request.nprobe) {
                    return Err(bad(format!("mixed ANN requires count=false and nprobe in 1..={MAX_MIXED_NPROBE}")));
                }
                let inference = &entry.config.index.inference;
                if !matches!(inference, Inference::External {
                    precision: Precision::F32, quantization: Quantization::None, similarity: VectorSimilarity::Cosine, ..
                }) {
                    return Err(bad("mixed ANN requires external unquantized F32 cosine vectors"));
                }
                let vector = anyseek::vector::parse_external_embedding(&request.query_vector, inference).map_err(bad)?;
                let fields = stored_fields(&entry, &request.fields);
                let query = TimeMixedQuery { window: request.recall.time,
                    temporal: request.temporal, lexical: request.query_string,
                    vector: Some((vector, AnnMode::Nprobe(request.nprobe))), entity: None,
                    facets: request.facet_filter, fields, offset: request.offset,
                    length: request.length, rrf: request.rrf };
                p.query_time_mixed(query, deadline).await.map_err(Error::from)
            }
            MixedTimeRequest::Entity(request) => {
                if !request.all || request.count {
                    return Err(bad("four-channel recall requires all=true and count=false"));
                }
                let vector = anyseek::vector::parse_external_embedding(
                    &request.query_vector, &entry.config.index.inference).map_err(bad)?;
                let fields = stored_fields(&entry, &request.fields);
                let query = TimeMixedQuery {
                    window: request.recall.time, temporal: request.temporal, lexical: Some(request.query_string),
                    vector: Some((vector, AnnMode::All)), entity: Some((request.recall.entity, request.rrf.entity_weight)),
                    facets: request.facet_filter, fields, offset: request.offset, length: request.length, rrf: request.rrf.into(),
                };
                p.query_time_mixed(query, deadline).await.map_err(Error::from)
            }
        }
    }).await?;
    let data = match (&mut result, entity_delivery) {
        (Ok(output), Some((tenant, id, residency))) => {
            let frame = output
                .entity_frame
                .take()
                .ok_or_else(|| storage("missing four-channel delivery proof"))?;
            let catalog = s.catalog.frame_generation(&tenant, &id, generation)?;
            TransportData::Entity(Arc::new(entity::Output::new(
                frame, catalog, residency, deadline,
            )))
        }
        (Ok(output), None) => {
            TransportData::Record(data.with_time_fence(output.delivery_time.clone()))
        }
        (Err(_), _) => TransportData::Record(data),
    };
    #[cfg(test)]
    if result.is_ok() {
        pause_event_read_handoff(s, deadline).await;
    }
    Ok((result, data))
}

#[cfg(test)]
async fn pause_event_read_handoff(s: &Service, deadline: tokio::time::Instant) {
    let gate = s.root.join(".test-event-read-handoff-pause");
    if gate.exists() {
        std::fs::write(s.root.join(".test-event-read-handoff-started"), b"ready").unwrap();
        while gate.exists() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
}

async fn query_collection(
    s: &Arc<Service>, key: String, id: String, request: SearchRequestObject, request_id: String,
    deadline: tokio::time::Instant,
) -> Result<(Result<QueryResponse, Error>, QueryOutput), Error> {
    let p = s.record(&key, &id).await?;
    let data = p.query_output_permit_after_publication().await?.with_residency(p.residency.clone());
    let mode = request.search_mode(s.default_nprobe).map_err(bad)?;
    let diagnostic_mode = match &mode {
        anyseek::search::SearchMode::Lexical if request.query_string.trim().is_empty() => "browse",
        anyseek::search::SearchMode::Lexical => "lexical",
        anyseek::search::SearchMode::Vector { .. } => "vector",
        anyseek::search::SearchMode::Hybrid { .. } => "hybrid",
    };
    if request.query_vector.is_none() && request.similarity_threshold.is_some() {
        return Err(bad("similarity_threshold requires query_vector"));
    }
    let catalog = s.catalog.frame_generation(&key, &id, p.generation)?;
    let result =s.catalog.authorized_generation(key, id, p.generation,move|entry|async move{
        let start=std::time::Instant::now();
        let vector=request.query_vector.as_ref().map(|value|anyseek::vector::parse_external_embedding(value,&entry.config.index.inference)).transpose().map_err(bad)?;
        let query=RecordQuery{temporal:request.temporal.clone(),text:request.query_string.clone(),vector,mode,query_type:request.query_type(),offset:request.offset,length:request.length,result_type:request.result_type(),fields:request.field_filter,filters:request.facet_filter,sort:request.result_sort};
        let fields = stored_fields(&entry, &request.fields);
        let (result, expiry) = p.query_with_delivery(query, Some(fields), Some(&request_id)).await?;
        let analysis = entry.config.analysis_contract()?;
        let progress = p.committed_progress().await;
        let diagnostics = diagnostics::QueryDiagnostics::new(request_id, diagnostic_mode, start.elapsed(), analysis.fingerprint, entry.config.embedding_space_id.as_deref(), progress);
        // Serialize directly from the admitted result. A serde_json::Value here
        // would duplicate every selected field before response encoding.
        Ok::<_,Error>((QueryResponse {
            original_query: request.query_string.clone(), query: request.query_string,
            time:start.elapsed().as_nanos(), offset:request.offset, length:request.length,
            count:result.hits.len(), count_total:request.count.then_some(result.count_total),
            query_terms:result.query_terms, hits:result.hits, visible_seq:result.visible_seq,
            evaluation_time_ms:result.evaluation_time_ms, statistics:result.statistics,
            diagnostics,
        }, expiry))
    }).await?;
    let (result, record) = match result {
        Ok((response, Some(expiry))) => (Ok(response), data.with_time_fence(expiry)),
        Ok((response, None)) => (Ok(response), data),
        Err(error) => (Err(error), data),
    };
    Ok((result, QueryOutput { record, catalog, deadline }))
}

/// Results and index progress for a scoped record query.
#[derive(Serialize)]
pub struct QueryResponse {
    diagnostics: diagnostics::QueryDiagnostics,
    original_query: String,
    query: String,
    time: u128,
    offset: usize,
    length: usize,
    count: usize,
    count_total: Option<usize>,
    query_terms: Vec<String>,
    hits: Vec<anyseek::record::RecordHit>,
    visible_seq: u64,
    evaluation_time_ms: u64,
    statistics: anyseek::record::RecordStatistics,
}

impl QueryResponse {
    /// Correlation ID for this query, generated by AnySeek.
    pub fn request_id(&self) -> &str { &self.diagnostics.request_id }
    /// Number of results matching the query, when requested.
    pub fn count_total(&self) -> Option<usize> { self.count_total }
    /// Ordered results in the captured index view.
    pub fn hits(&self) -> &[anyseek::record::RecordHit] { &self.hits }
}

// Keep source/data validity checks at headers and body handoff; no credential recheck.
async fn delivery_gate(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let response = next.run(request).await;
    let data = transport_data(&response);
    match deliver_after_publication(data.as_ref(), || response).await { Ok(response)=>response, Err(error)=>error.into_response() }

}
struct AdmissionBody {
    inner: Body,
    scope: ResourceScope,
    _activity: anyseek::resources::Activity,
}
impl http_body::Body for AdmissionBody {
    type Data = Bytes;
    type Error = axum::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        let scope = self.scope.clone();
        let activity = self._activity.clone();
        // A publication waiter spawned by DataBody must inherit the admitted
        // activity and budget even when hyper polls outside the handler task.
        let frame = {
            let polling = std::future::poll_fn(|cx| Pin::new(&mut self.inner).poll_frame(cx));
            let contextual = activity.clone().run(scope.clone().run(polling));
            tokio::pin!(contextual);
            contextual.poll(cx)
        };
        frame.map(|frame| frame.map(|frame| frame.map(|frame| frame.map_data(|bytes| {
            Bytes::from_owner(admission::OutputBytes { bytes, _scope: scope, _activity: Some(activity) })
        }))))
    }
}
// Rejection occurs before reading the request body. HTTP/1 connections cannot
// safely be reused with unread body bytes; declare closure instead of inducing
// a later Broken pipe for an unrelated operation. HTTP/2 forbids this header.
fn admission_refusal(error: Error, version: axum::http::Version) -> Response {
    let mut response = error.into_response();
    if matches!(version, axum::http::Version::HTTP_10 | axum::http::Version::HTTP_11) {
        response.headers_mut().insert(axum::http::header::CONNECTION, axum::http::HeaderValue::from_static("close"));
    }
    response
}

async fn request_guard(
    State(service): State<Arc<Service>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let version = request.version();
    // This root ticket covers preflight, the handler, detached descendants and
    // the response body. Admission and stopping share one atomic boundary.
    let Some(activity) = service.lifecycle.enter() else {
        return admission_refusal(Error(StatusCode::SERVICE_UNAVAILABLE, "shutting_down", "service is shutting down".into()), version);
    };
    activity.clone().run(request_admitted(service, request, next, activity)).await
}

async fn request_admitted(
    service: Arc<Service>, request: axum::extract::Request,
    next: axum::middleware::Next, activity: anyseek::resources::Activity,
) -> Response {
    let version = request.version();
    let deadline = tokio::time::Instant::now() + service.request_timeout;
    let path = request.extensions().get::<axum::extract::MatchedPath>()
        .map(axum::extract::MatchedPath::as_str);
    let event_checkpoint = request.method() == axum::http::Method::POST && path == Some(EVENT_TIME_CHECKPOINT_PATH);
    let checkpoint = (request.method() == axum::http::Method::POST
        && matches!(path, Some(EVENT_TIME_CHECKPOINT_PATH | entity::CHECKPOINT_PATH)))
        .then(ProjectionCheckpointWait::default);
    let event_time_read = path == Some(EVENT_TIME_QUERY_PATH);
    let entity_read = path == Some(entity::QUERY_PATH);
    if entity_read && tokio::time::Instant::now() >= deadline {
        return admission_refusal(RecordError::Busy.into(), version);
    }
    let checkpoint_error = |error| if event_checkpoint { event_time_checkpoint_error(error) } else { error };
    let read_timeout = || Error(StatusCode::TOO_MANY_REQUESTS, "busy", "event-time query deadline exceeded".into());
    let (mut request, scope) = match tokio::time::timeout_at(deadline, admission::request(&service, request)).await {
        Ok(Ok(value)) => value,
        Ok(Err(error)) => {
            return admission_refusal(checkpoint_error(error), version);
        }
        // No handler or owned data task has started. A previous attempt can
        // still be running, so callers must keep the original operation ID.
        Err(_) => {
            let error = if let Some(wait) = &checkpoint {
                checkpoint_error(wait.timeout_error())
            } else if entity_read {
                RecordError::Busy.into()
            } else if event_time_read {
                read_timeout()
            } else {
                Error(StatusCode::TOO_MANY_REQUESTS, "busy", "admission deadline exceeded; retry the original operation identity".into())
            };
            return admission_refusal(error, version);
        }
    };
    if let Some(wait) = &checkpoint {
        request.extensions_mut().insert(wait.0.clone());
    }
    if request.uri().path().ends_with("/query")
        && request.uri().query().is_some_and(|q| !q.is_empty())
    {
        return bad("query parameters belong in the JSON body").into_response();
    }
    let principal = request.extensions().get::<Principal>().cloned();
    let collection = request.extensions().get::<admission::RoutedCollection>().cloned();
    let read = Arc::new(std::sync::atomic::AtomicBool::new(event_time_read));
    let run = async move {
        match principal {
            Some(principal) => AUTHENTICATED.scope(principal.0, next.run(request)).await,
            None => next.run(request).await,
        }
    };
    let response =
        match tokio::time::timeout_at(deadline, scope.clone().run(
            REQUEST_DEADLINE.scope(deadline, EVENT_TIME_READ.scope(read.clone(), ROUTED_COLLECTION.scope(collection, run))))).await {
            Ok(response) => response,
            Err(_) if entity_read => Error::from(RecordError::Busy).into_response(),
            Err(_) if read.load(std::sync::atomic::Ordering::Acquire) => read_timeout().into_response(),
            Err(_) => {
                let error = if let Some(wait) = &checkpoint {
                    checkpoint_error(wait.timeout_error())
                } else {
                    Error(StatusCode::SERVICE_UNAVAILABLE, "outcome_unknown",
                        "request deadline exceeded; retry the original operation identity".into())
                };
                error.into_response()
            }
        };
    let (parts, body) = response.into_parts();
    Response::from_parts(
        parts,
        Body::new(AdmissionBody {
            inner: body,
            scope,
            _activity: activity,
        }),
    )
}

/// Expose the configured HTTP service.
pub fn router(service: Arc<Service>) -> Router {
    Service::start_reclamation(&service);
    let app = Router::new()
        .route("/api/v1/live", get(|| async { Json(crate::VERSION) }))
        .route("/api/v1/index", get(list_collections).post(create_collection))
        .route("/api/v1/restore", post(restore))
        .route("/api/v1/index/{id}/doc/{record_id}/status", get(record_status))
        .route("/api/v1/backups", get(list_backups))
        .route("/api/v1/service-backups", post(service_backup))
        .route("/api/v1/service-restores", post(service_restore))
        .route("/api/v1/backups/{id}", axum::routing::delete(retire_backup))
        .route("/api/v1/index/{id}/backup", post(backup))
        .route(
            "/api/v1/index/{id}",
            get(info).patch(checkpoint).delete(delete_collection),
        )
        .route("/api/v1/index/{id}/doc/{record_id}", get(read))
        .route("/api/v1/index/{id}/ingest", get(index_progress))
        .route("/api/v1/index/{id}/query", post(query))
        .route(EVENT_TIME_QUERY_PATH, post(event_time_query))
        .route(EVENT_TIME_CHECKPOINT_PATH, post(event_time_checkpoint))
        .route(entity::QUERY_PATH, post(entity::query))
        .route(entity::CHECKPOINT_PATH, post(entity::checkpoint))
        .route("/api/v1/index/{id}/iterator", post(iterate))
        .route("/api/v1/index/{id}/batch", post(batch))
        .route("/api/v1/index/{id}/group/replace", post(replace_group))
        .route(GROUP_WITHDRAW_PATH, post(withdraw_group))
        .route(GROUP_READ_PATH, post(read_groups))
        .route("/api/v1/index/{id}/group", get(group_version))
        .route("/api/v1/index/{id}/delete-plan", post(deletion_plan))
        .route(
            "/api/v1/index/{id}/operation/{epoch}/{nonce}",
            get(operation),
        )
        .route(
            "/api/v1/catalog/operation/{epoch}/{nonce}",
            get(catalog_operation),
        );
    service_layers(app.fallback(|| async { not_found() }), service)
}

fn service_layers(app: Router<Arc<Service>>, service: Arc<Service>) -> Router {
    app
        .layer(DefaultBodyLimit::max(MAX_BODY))
        // Header publication waiting belongs to the admitted request's original
        // deadline, resource scope and lifecycle, not an unbounded outer layer.
        .layer(axum::middleware::from_fn(delivery_gate))
        .layer(axum::middleware::from_fn_with_state(
            service.clone(),
            request_guard,
        ))
        .layer(axum::middleware::from_fn(diagnostics::request_id))
        .with_state(service)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn admission_errors_do_not_claim_a_definitive_write_rejection() {
        for error in [Error::from(RecordError::Busy), Error::from(CatalogError::Busy)] {
            assert_eq!(error.0, StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(error.1, "busy");
        }
    }
    fn path() -> PathBuf {
        let base = std::env::var_os("ANYSEEK_TEST_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        std::fs::create_dir_all(&base).unwrap();
        base.join(format!("service-{:032x}", rand::random::<u128>()))
    }
    #[tokio::test]
    async fn reclamation_waits_for_service_backup_before_catalog_lifecycle() {
        let (service,root,_) = setup().await;
        let records = service.records.snapshot().unwrap();
        let entry = service.catalog.listing("tenant").await.unwrap().remove(0);
        service.catalog.execute(CatalogRequest {operation_id:OperationId::new("delete-for-gc".into()),
            command:CatalogCommand::DeleteCollection {tenant_id:"tenant".into(),collection_id:"c".into()}}).await.unwrap();
        let backup_gate = service.control.clone().lock_owned().await;
        let owner = service.clone();
        let old = entry.clone();
        let mut reclaim = tokio::spawn(async move {owner.reclaim_collection(old).await});
        assert!(tokio::time::timeout(std::time::Duration::from_millis(100),&mut reclaim).await.is_err());
        assert!(!service.catalog.collections().await.unwrap()[0].reclaiming);
        let archive = root.with_extension("archive");
        tokio::time::timeout(std::time::Duration::from_secs(10),service.catalog.backup_service(
            root.clone(),archive.clone(),"before-gc".into(),records)).await.unwrap().unwrap();
        drop(backup_gate);
        assert!(!tokio::time::timeout(std::time::Duration::from_secs(10),reclaim).await.unwrap().unwrap().unwrap(),
            "the retained Record owner still protects the files");
        service.records.remove(&entry.scope());
        tokio::time::timeout(std::time::Duration::from_secs(10),async {
            while !service.reclaim_collection(entry.clone()).await.unwrap() {tokio::task::yield_now().await;}
        }).await.unwrap();
        drop(service);
        std::fs::remove_dir_all(root).unwrap(); std::fs::remove_dir_all(archive).unwrap();
    }
    #[tokio::test]
    async fn service_reclaims_only_owned_abandoned_export_directories() {
        let (service,root,_) = setup().await;
        let entry = service.catalog.listing("tenant").await.unwrap().remove(0);
        let parent = root.join(entry.directory()).parent().unwrap().to_path_buf();
        drop(service);
        let prepared = parent.join(format!(".partition-prepare-{:032x}",3));
        let unrelated = parent.join(".partition-prepare-unowned");
        std::fs::create_dir(&prepared).unwrap();
        std::fs::write(prepared.join("partial"),b"unpublished").unwrap();
        std::fs::create_dir(&unrelated).unwrap();
        let owned=root.join(format!(".s3-service-export-{:032x}",1));
        let foreign=root.join(".s3-service-export-foreign");
        let file=root.join(format!(".s3-service-export-{:032x}",2));
        std::fs::create_dir(&owned).unwrap();
        std::fs::write(owned.join("partial-input"),b"incomplete").unwrap();
        std::fs::create_dir(&foreign).unwrap();
        std::fs::write(&file,b"unowned file").unwrap();
        let service=Service::open_http(&root,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
        assert!(!owned.exists());assert!(foreign.exists());assert!(file.exists());
        assert!(!prepared.exists()); assert!(unrelated.exists());
        assert!(service.record("tenant","c").await.is_ok());
        drop(service);std::fs::remove_dir_all(root).unwrap();
    }
    pub(super) fn master_headers()->HeaderMap{
        let mut headers=HeaderMap::new();headers.insert("apikey",STANDARD.encode(Sha256::digest(b"anyseek-unit-test-secret")).parse().unwrap());headers
    }
    pub(super) async fn setup() -> (Arc<Service>,PathBuf,HeaderMap) {
        let path=path();let service=Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
        let mut headers=master_headers();headers.insert(TENANT_HEADER,"tenant".parse().unwrap());
        let create=json!({"operation_id":OperationId::new("create".into()),"collection_id":"c","config":{"index_name":"test","schema":[{"field":"body","field_type":"Text"}]}});
        create_collection(State(service.clone()),headers.clone(),serde_json::to_vec(&create).unwrap().into()).await.unwrap();
        (service,path,headers)
    }
    #[tokio::test]
    async fn cold_open_rejects_catalog_configuration_mismatch() {
        use tower::ServiceExt;

        let (service, root, headers) = setup().await;
        let entry = service.catalog.collection_entry("tenant", "c").await.unwrap();
        let partition_path = root.join(entry.directory());
        let retained = root.join("retained-partition");
        service.shutdown().wait().await.unwrap();
        std::fs::rename(&partition_path, &retained).unwrap();

        let mut wrong_config = entry.config.clone();
        wrong_config.schema[0].field = "alternate".into();
        for sealed in [false, true] {
            let wrong = RecordPartition::create(&partition_path, wrong_config.clone())
                .await
                .unwrap();
            wrong
                .write(RecordWrite {
                    operation_id: OperationId::new("wrong-partition".into()),
                    record_id: "wrong".into(),
                    expected: crate::record::ExpectedVersion::Absent,
                    document: Some([("alternate".into(), json!("synthetic"))].into()),
                    vector_patch: None,
                    temporal: None,
                })
                .await
                .unwrap();
            if sealed {
                assert_eq!(wrong.compact_journal().await.unwrap(), 1);
            }
            wrong.finish_service_shutdown().await.unwrap();
            drop(wrong);

            let Err(error) = local::LocalEngine::open(&root, false).await else {
                panic!("embedded open accepted the mismatched root: sealed={sealed}");
            };
            assert_eq!(error.code(), "open_failed", "sealed={sealed}");

            let service = Service::open_http(
                &root,
                std::num::NonZeroUsize::new(200).unwrap(),
                "anyseek-unit-test-secret",
            )
            .await
            .unwrap();
            let response = router(service.clone())
                .oneshot(
                    axum::http::Request::builder()
                        .uri("/api/v1/index/c")
                        .header("apikey", headers["apikey"].clone())
                        .header(TENANT_HEADER, "tenant")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "sealed={sealed}");
            let body: Value = serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), MAX_RESPONSE)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(body["code"], "storage_error", "sealed={sealed}");
            service.shutdown().wait().await.unwrap();
            std::fs::remove_dir_all(&partition_path).unwrap();
        }

        std::fs::rename(retained, partition_path).unwrap();
        let engine = local::LocalEngine::open(&root, false).await.unwrap();
        let info = engine.collection_info("tenant", "c").await.unwrap();
        assert_eq!(info["schema"][0]["field"], "body");
        engine.shutdown().await.unwrap();
        drop(engine);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn shutdown_refuses_new_roots_but_finishes_admitted_batch_and_consumers() {
        use tower::ServiceExt;
        let (service, path, headers) = setup().await;
        let app = router(service.clone());
        let entry = service.catalog.collection_entry("tenant", "c").await.unwrap();
        let partition_path = path.join(entry.directory());
        #[cfg(feature="fault-injection")]
        for lane in ["lexical", "vector"] {
            std::fs::write(partition_path.join(format!(".test-{lane}-consumer-pause")), b"pause").unwrap();
        }
        let operation = OperationId::new("shutdown-admitted".into());
        let write = json!({"writes":[{"operation_id":operation,"record_id":"r","expected":"Absent","document":{"body":"alpha"}}]});
        let (started, admitted) = tokio::sync::oneshot::channel();
        let (release, blocked) = tokio::sync::oneshot::channel();
        let body = Body::from_stream(futures::stream::once(async move {
            started.send(()).unwrap();
            blocked.await.unwrap();
            Ok::<_,std::io::Error>(Bytes::from(serde_json::to_vec(&write).unwrap()))
        }));
        let request = axum::http::Request::builder().method("POST").uri("/api/v1/index/c/batch")
            .header("apikey",headers["apikey"].clone()).header(TENANT_HEADER,"tenant").body(body).unwrap();
        let caller = tokio::spawn(app.clone().oneshot(request));
        admitted.await.unwrap(); // Authenticated root accepted, no command enqueued yet.
        service.stop_accepting();
        let read = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = read.clone();
        let denied = axum::http::Request::builder().method("POST").uri("/api/v1/index/c/batch")
            .header("apikey",headers["apikey"].clone()).header(TENANT_HEADER,"tenant")
            .body(Body::from_stream(futures::stream::once(async move {
                observed.store(true,std::sync::atomic::Ordering::Release);
                Ok::<_,std::io::Error>(Bytes::from_static(b"{}"))
            }))).unwrap();
        let response = app.clone().oneshot(denied).await.unwrap();
        assert_eq!(response.status(),StatusCode::SERVICE_UNAVAILABLE);
        let error:Value = serde_json::from_slice(&axum::body::to_bytes(response.into_body(),MAX_RESPONSE).await.unwrap()).unwrap();
        assert_eq!(error["code"],"shutting_down");
        assert!(!read.load(std::sync::atomic::Ordering::Acquire));
        release.send(()).unwrap();
        let response = caller.await.unwrap().unwrap();
        assert_eq!(response.status(),StatusCode::OK);
        // Keeping the unconsumed admitted response also keeps its activity live.
        drop(app);
        let mut shutdown = service.shutdown();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20),shutdown.wait()).await.is_err());
        assert!(Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.is_err());
        let body:Value = serde_json::from_slice(&axum::body::to_bytes(response.into_body(),MAX_RESPONSE).await.unwrap()).unwrap();
        assert_eq!(body["results"][0]["code"],"applied");
        #[cfg(feature="fault-injection")]
        {
            tokio::time::timeout(std::time::Duration::from_secs(5),async {
                while ["lexical","vector"].iter().any(|lane| !partition_path.join(format!(".test-{lane}-consumer-started")).exists()) {
                    tokio::task::yield_now().await;
                }
            }).await.unwrap();
            assert!(tokio::time::timeout(std::time::Duration::from_millis(20),shutdown.wait()).await.is_err());
            for lane in ["lexical","vector"] {std::fs::remove_file(partition_path.join(format!(".test-{lane}-consumer-pause"))).unwrap();}
        }
        let _ = partition_path;
        tokio::time::timeout(std::time::Duration::from_secs(10),shutdown.wait()).await.unwrap().unwrap();
        shutdown.wait().await.unwrap(); // Repeated waits observe the same completion.
        let reopened = Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
        let record = reopened.record("tenant","c").await.unwrap();
        assert_eq!(record.operation(&operation).await.unwrap().unwrap().seq,1);
        assert!(record.get("r").await.unwrap().is_some());
        drop(record);
        reopened.shutdown().wait().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn shutdown_keeps_cancelled_owned_write_and_allows_wait_retry() {
        let (service,path,headers) = setup().await;
        let activity = service.lifecycle.enter().unwrap();
        let owner = service.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, blocked) = tokio::sync::oneshot::channel();
        let operation = OperationId::new("shutdown-cancelled".into());
        let body = serde_json::to_vec(&json!({"writes":[{"operation_id":operation,"record_id":"r","expected":"Absent","document":{"body":"alpha"}}]})).unwrap();
        let caller = tokio::spawn(activity.run(owned(async move {
            started.send(()).unwrap();
            blocked.await.unwrap();
            batch(State(owner),headers,Path("c".into()),body.into()).await
        })));
        ready.await.unwrap();
        caller.abort(); let _ = caller.await;
        let mut shutdown = service.shutdown();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20),shutdown.wait()).await.is_err());
        assert!(Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.is_err());
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10),shutdown.wait()).await.unwrap().unwrap();
        let reopened = Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
        let record = reopened.record("tenant","c").await.unwrap();
        assert_eq!(record.operation(&operation).await.unwrap().unwrap().seq,1);
        drop(record);
        reopened.shutdown().wait().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn shutdown_failed_owner_keeps_root_until_process_exit() {
        let runtime = || tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        if let Some(path) = std::env::var_os("ANYSEEK_TEST_SHUTDOWN_FAILED_ROOT") {
            let path = PathBuf::from(path);
            let first = runtime();
            first.block_on(async {
                let service = Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
                let config = record_config(serde_json::from_value(json!({"index_name":"test","schema":[{"field":"body","field_type":"Text"}]})).unwrap(),None).unwrap();
                let partition = RecordPartition::create(&path.join("held-partition"),config).await.unwrap();
                service.records.install("held".into(), partition.clone()).ok().unwrap();
                let mut shutdown = service.shutdown();
                assert!(shutdown.wait().await.unwrap_err().contains("partition shutdown"));
                drop(shutdown);
                drop(partition);
            });
            drop(first);
            runtime().block_on(async {
                assert!(Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.is_err());
            });
            return;
        }
        let path = path();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("server::record_service::tests::shutdown_failed_owner_keeps_root_until_process_exit")
            .arg("--exact").arg("--nocapture")
            .env("ANYSEEK_TEST_SHUTDOWN_FAILED_ROOT", &path).output().unwrap();
        assert!(child.status.success(), "{}\n{}", String::from_utf8_lossy(&child.stdout),String::from_utf8_lossy(&child.stderr));
        runtime().block_on(async {
            let service = Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
            service.shutdown().wait().await.unwrap();
        });
        std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn shutdown_waits_for_transport_owners_and_reuses_completion() {
        let path = path();
        let service = Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
        let transport = service.clone();
        let mut first = service.shutdown();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20),first.wait()).await.is_err());
        assert!(Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.is_err());
        let mut second = transport.shutdown();
        tokio::time::timeout(std::time::Duration::from_secs(5),first.wait()).await.unwrap().unwrap();
        second.wait().await.unwrap();
        let service = Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
        service.shutdown().wait().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn shutdown_waits_for_transport_frames_after_body_drop() {
        use tower::ServiceExt;
        use http_body::Body as _;
        let (service,path,_) = setup().await;
        let app = router(service.clone());
        let response = app.clone().oneshot(axum::http::Request::builder().uri("/api/v1/live").body(Body::empty()).unwrap()).await.unwrap();
        let mut body = response.into_body();
        let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await.unwrap().unwrap();
        drop(body);
        drop(app);
        let mut shutdown = service.shutdown();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20),shutdown.wait()).await.is_err());
        drop(frame);
        tokio::time::timeout(std::time::Duration::from_secs(5),shutdown.wait()).await.unwrap().unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }
    async fn tenant_api(app:&Router,method:&str,path:&str,key:&str,value:Option<Value>)->(StatusCode,Value){
        use tower::ServiceExt;
        let body=value.map(|v|serde_json::to_vec(&v).unwrap()).unwrap_or_default();
        let request=axum::http::Request::builder().method(method).uri(path).header("apikey",key).header(TENANT_HEADER,"tenant").header("content-type","application/json").body(Body::from(body)).unwrap();
        let response=app.clone().oneshot(request).await.unwrap();let status=response.status();
        let value=serde_json::from_slice(&axum::body::to_bytes(response.into_body(),MAX_RESPONSE).await.unwrap()).unwrap();(status,value)
    }
    pub(super) async fn namespace_api(app:&Router, method:&str, path:&str, tenant:&str, value:Option<Value>) -> (StatusCode, Value) {
        let response = namespace_response(app, method, path, tenant, value).await;
        let code=response.status();
        let raw=axum::body::to_bytes(response.into_body(),MAX_RESPONSE).await.unwrap();
        (code,serde_json::from_slice(&raw).unwrap())
    }
    pub(super) async fn namespace_response(app:&Router, method:&str, path:&str, tenant:&str, value:Option<Value>) -> Response {
        use tower::ServiceExt;
        let master=master_headers();
        let body=value.map(|v|serde_json::to_vec(&v).unwrap()).unwrap_or_default();
        let request=axum::http::Request::builder().method(method).uri(path)
            .header("apikey",master["apikey"].clone()).header(TENANT_HEADER,tenant)
            .header("content-type","application/json").body(Body::from(body)).unwrap();
        app.clone().oneshot(request).await.unwrap()
    }
    // Reading to EOF and checking the terminal chunk exercises the protected
    // body and the socket handoff as well as the status returned by the router.
    async fn point_tcp_get(address: std::net::SocketAddr, key: &str, path: &str) -> (StatusCode, Value) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\napikey: {key}\r\nX-AnySeek-Tenant: tenant\r\n\r\n");
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).await.unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        let status = headers.lines().next().unwrap().split_whitespace().nth(1).unwrap();
        let body = if headers.lines().any(|line| line == "transfer-encoding: chunked") {
            let (size, bytes) = body.split_once("\r\n").unwrap();
            let size = usize::from_str_radix(size, 16).unwrap();
            assert_eq!(&bytes[size..], "\r\n0\r\n\r\n");
            &bytes[..size]
        } else {
            body
        };
        (StatusCode::from_bytes(status.as_bytes()).unwrap(), serde_json::from_str(body).unwrap())
    }

    #[tokio::test]
    async fn point_reads_return_published_rows_while_batch_holds_admission() {
        use std::time::Duration;

        let (service, path, headers) = setup().await;
        let key = headers["apikey"].to_str().unwrap();
        let app = router(service.clone());
        let sdk = local::LocalEngine::from_test_service(service.clone());
        let record = service.record("tenant", "c").await.unwrap();
        let root = path.join(service.catalog.collection_entry("tenant", "c").await.unwrap().directory());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let network_app = app.clone();
        let transport = tokio::spawn(async move {
            axum::serve(listener, network_app).with_graceful_shutdown(async {
                let _ = stopped.await;
            }).await.unwrap();
        });
        let batch = "/api/v1/index/c/batch";
        let doc = "/api/v1/index/c/doc/r";
        let missing = "/api/v1/index/c/doc/missing";
        let write = |nonce: &str, id: &str, expected: Value, body: Option<&str>| {
            json!({"writes": [{
                "operation_id": OperationId::new(nonce.into()),
                "record_id": id,
                "expected": expected,
                "document": body.map(|value| json!({"body":value})),
            }]})
        };
        let wait_marker = |marker: PathBuf| async move {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !marker.exists() { tokio::time::sleep(Duration::from_millis(1)).await; }
            }).await.unwrap();
        };
        let (status, response) = tenant_api(&app, "POST", batch, key,
            Some(write("seed", "r", json!("Absent"), Some("sealed")))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response["results"][0]["receipt"]["version"], 1);
        record.compact_journal().await.unwrap();
        assert!(crate::record::tests::test_has_sealed_record_source(&record, "r").await);

        let gate = root.join(".test-write-admission-pause");
        std::fs::write(&gate, b"pause").unwrap();
        let app_writer = app.clone();
        let writer_key = key.to_owned();
        let update = write("update", "r", json!({"Match":1}), Some("confirmed"));
        let writer = tokio::spawn(async move {
            tenant_api(&app_writer, "POST", batch, &writer_key, Some(update)).await
        });
        wait_marker(root.join(".test-write-admission-started")).await;
        let reads = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(
                point_tcp_get(address, key, doc),
                point_tcp_get(address, key, missing),
                sdk.get("tenant", "c", "r"),
                sdk.get("tenant", "c", "missing"),
            )
        }).await;
        assert!(!writer.is_finished());
        std::fs::remove_file(gate).unwrap();
        let (status, response) = writer.await.unwrap();
        let ((http, body), (http_miss, miss), sdk_row, sdk_miss) =
            reads.expect("all four point reads must finish before write admission resumes");
        assert_eq!(http, StatusCode::OK);
        assert_eq!(body["document"]["body"], "sealed");
        assert_eq!(http_miss, StatusCode::NOT_FOUND);
        assert_eq!(miss["code"], "not_found");
        assert_eq!(sdk_row.unwrap().unwrap().version, 1);
        assert!(sdk_miss.unwrap().is_none());
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response["results"][0]["receipt"]["version"], 2);
        assert_eq!(point_tcp_get(address, key, doc).await.1["document"]["body"], "confirmed");
        assert_eq!(sdk.get("tenant", "c", "r").await.unwrap().unwrap().version, 2);

        let delete = write("delete", "r", json!({"Match":2}), None);
        let (_, response) = tenant_api(&app, "POST", batch, key, Some(delete.clone())).await;
        assert_eq!(response["results"][0]["receipt"]["version"], 3);
        assert_eq!(tenant_api(&app, "POST", batch, key, Some(delete)).await.1, response);
        assert_eq!(point_tcp_get(address, key, doc).await.0, StatusCode::NOT_FOUND);
        assert!(sdk.get("tenant", "c", "r").await.unwrap().is_none());

        let (clock, now) = crate::record::tests::test_clock(&record).await;
        let mut ttl = write("ttl", "ttl", json!("Absent"), Some("expiring"));
        ttl["writes"][0]["temporal"] = json!({"expire_at_ms": now + 50});
        let (_, receipt) = tenant_api(&app, "POST", batch, key, Some(ttl)).await;
        assert_eq!(receipt["results"][0]["receipt"]["version"], 1);
        let ttl_doc = "/api/v1/index/c/doc/ttl";
        assert_eq!(point_tcp_get(address, key, ttl_doc).await.0, StatusCode::OK);
        assert!(sdk.get("tenant", "c", "ttl").await.unwrap().is_some());
        for at in [now + 50, now + 10] {
            clock.set(at);
            assert_eq!(point_tcp_get(address, key, ttl_doc).await.0, StatusCode::NOT_FOUND);
            assert!(sdk.get("tenant", "c", "ttl").await.unwrap().is_none());
        }

        let pause = root.join(".test-lexical-consumer-pause");
        let consumer = root.join(".test-lexical-consumer-started");
        let failure = root.join(".test-lexical-consumer-fail");
        event_time_tests::wait_index_cut(&record, 4).await;
        for (id, fail) in [("published", false), ("recoverable", true)] {
            std::fs::write(&pause, b"pause").unwrap();
            let partition = (*record).clone();
            let value = write(id, id, json!("Absent"), Some("durable"));
            let command: RecordWrite = serde_json::from_value(value["writes"][0].clone()).unwrap();
            // Exercise pending publication on the low-level indexed write path.
            let writer = tokio::spawn(async move {
                partition.write(command).await
            });
            wait_marker(consumer.clone()).await;
            let endpoint = format!("/api/v1/index/c/doc/{id}");
            let mut http = std::pin::pin!(point_tcp_get(address, key, &endpoint));
            let mut local = std::pin::pin!(sdk.get("tenant", "c", id));
            let wait = Duration::from_millis(30);
            let (http_pending, sdk_pending) = tokio::join!(
                tokio::time::timeout(wait, &mut http),
                tokio::time::timeout(wait, &mut local),
            );
            assert!(http_pending.is_err() && sdk_pending.is_err());
            assert!(!writer.is_finished());
            if fail {
                std::fs::write(&failure, b"fail").unwrap();
            }
            std::fs::remove_file(&consumer).unwrap();
            std::fs::remove_file(&pause).unwrap();
            let response = tokio::time::timeout(Duration::from_secs(5), writer).await.unwrap().unwrap();
            let ((status, row), local) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(http, local)
            }).await.unwrap();
            if fail {
                assert!(matches!(response, Err(RecordError::DurablePending(6))));
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(row["code"], "recovery_required");
                assert!(row.get("document").is_none());
                assert_eq!(local.unwrap_err().code(), "recovery_required");
                std::fs::remove_file(&failure).unwrap();
            } else {
                assert_eq!(response.unwrap().version, 1);
                assert_eq!(status, StatusCode::OK);
                assert_eq!(row["document"]["body"], "durable");
                assert_eq!(local.unwrap().unwrap().version, 1);
            }
        }

        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), transport).await.unwrap().unwrap();
        drop(record);
        drop(app);
        drop(service);
        tokio::time::timeout(Duration::from_secs(5), sdk.shutdown()).await.unwrap().unwrap();
        let sdk = local::LocalEngine::open(&path, false).await.unwrap();
        assert!(sdk.get("tenant", "c", "r").await.unwrap().is_none());
        assert_eq!(sdk.get("tenant", "c", "recoverable").await.unwrap().unwrap().version, 1);
        tokio::time::timeout(Duration::from_secs(5), sdk.shutdown()).await.unwrap().unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn group_http_replaces_replays_clears_and_preserves_independent_writes() {
        let (service,path,headers)=setup().await;
        let app=router(service.clone());let key=headers["apikey"].to_str().unwrap();
        let id="guide / 章节";
        let uri="/api/v1/index/c/group?group_id=guide%20%2F%20%E7%AB%A0%E8%8A%82";
        assert_eq!(tenant_api(&app,"GET",uri,key,None).await.0,StatusCode::NOT_FOUND);
        let request=|nonce:&str,version:u64,ids:&[&str]|json!({"operation_id":OperationId::new(nonce.into()),
            "group_id":id,"expected_group_version":version,"records":ids.iter().map(|id|
                json!({"record_id":id,"document":{"body":"alpha"}})).collect::<Vec<_>>()});
        let first=request("group-first",0,&["a","b","c"]);
        let (status,receipt)=tenant_api(&app,"POST","/api/v1/index/c/group/replace",key,Some(first.clone())).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(receipt["atomic"],true);
        assert_eq!(receipt["receipt"]["group_version"],1);assert_eq!(receipt["receipt"]["record_count"],3);
        let (status,second)=tenant_api(&app,"POST","/api/v1/index/c/group/replace",key,Some(request("group-second",1,&["a","d"]))).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(second["receipt"]["group_version"],2);
        let (status,replay)=tenant_api(&app,"POST","/api/v1/index/c/group/replace",key,Some(first)).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(replay,receipt);
        let partition=service.record("tenant","c").await.unwrap();
        let sdk = local::LocalEngine::from_test_service(service.clone());
        let groups = json!({"group_ids":["missing",id],"fields":["body"]});
        let (status, snapshot) = tenant_api(&app,"POST","/api/v1/index/c/group/read",key,Some(groups.clone())).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(snapshot["visible_seq"], second["receipt"]["seq"]);
        assert_eq!(snapshot["groups"][0], json!({"group_id":"missing","group_version":null,"records":[]}));
        assert_eq!(snapshot["groups"][1]["group_id"], id);
        assert_eq!(snapshot["groups"][1]["group_version"], 2);
        assert_eq!(snapshot["groups"][1]["records"][0]["record_id"], "a");
        assert_eq!(snapshot["groups"][1]["records"][0]["version"], 2);
        assert_eq!(snapshot["groups"][1]["records"][1]["record_id"], "d");
        assert_eq!(snapshot["groups"][1]["records"][1]["document"], json!({"body":"alpha"}));
        let local = sdk.read_groups("tenant", "c", serde_json::from_value(groups.clone()).unwrap()).await.unwrap();
        assert_eq!(local.visible_seq, snapshot["visible_seq"].as_u64().unwrap());
        assert_eq!(serde_json::to_value(local.groups).unwrap(), snapshot["groups"]);
        assert!(sdk.read_groups("another-tenant", "c", serde_json::from_value(groups.clone()).unwrap()).await.is_err());
        let duplicate = json!({"group_ids":[id,id]});
        let (status, result) = tenant_api(&app,"POST","/api/v1/index/c/group/read",key,Some(duplicate)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(result.get("groups").is_none());
        for (member, visible) in [("a", true), ("b", false), ("c", false), ("d", true)] {
            let point = format!("/api/v1/index/c/doc/{member}");
            assert_eq!(tenant_api(&app, "GET", &point, key, None).await.0,
                if visible { StatusCode::OK } else { StatusCode::NOT_FOUND });
            assert_eq!(sdk.get("tenant", "c", member).await.unwrap().is_some(), visible);
        }
        drop(sdk);
        let pending = namespace_response(&app, "POST", "/api/v1/index/c/group/read", "tenant", Some(groups.clone())).await;
        assert_eq!(pending.status(), StatusCode::OK);
        let (status,current)=tenant_api(&app,"GET",uri,key,None).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(current,json!({"group_id":id,"group_version":2}));
        let write=json!({"operation_id":OperationId::new("owned".into()),"record_id":"a","expected":"Any","document":{"body":"must not replace member"}});
        let (status,result)=tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(json!({"writes":[write]}))).await;
        assert_eq!(status,StatusCode::OK);
        let item=&result["results"][0];
        assert!(item.get("receipt").is_none());
        assert_eq!(item["code"],"conflict");
        let (status,clear)=tenant_api(&app,"POST","/api/v1/index/c/group/replace",key,Some(request("group-clear",2,&[]))).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(clear["receipt"]["record_count"],0);
        assert_eq!(tenant_api(&app,"GET",uri,key,None).await.1["group_version"],3);
        let (status, snapshot) = tenant_api(&app,"POST","/api/v1/index/c/group/read",key,Some(groups)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(snapshot["groups"][1], json!({"group_id":id,"group_version":3,"records":[]}));
        assert_eq!(partition.statistics().await.unwrap().retained_operations,3);
        let value=json!({"writes":[{"operation_id":OperationId::new("standalone".into()),"record_id":"standalone","expected":"Absent","document":{"body":"alpha"}}]});
        let (status,result)=tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(value)).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(result["atomic"],false);
        let item=&result["results"][0];
        assert_eq!(item["code"],"applied","{result}");
        assert_eq!(item["receipt"]["record_id"],"standalone");
        let retire = json!({"operation_id":OperationId::new("retire-group-collection".into())});
        assert_eq!(tenant_api(&app, "DELETE", "/api/v1/index/c", key, Some(retire)).await.0, StatusCode::OK);
        assert!(axum::body::to_bytes(pending.into_body(), MAX_RESPONSE).await.is_err());
        drop(partition);drop(app);service.shutdown().wait().await.unwrap();std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn group_http_and_sdk_report_archive_withdrawal_as_unsupported_before_write() {
        let (service, root, _) = setup().await;
        let app = router(service.clone());
        let replace = |version, ids: &[&str]| json!({
            "operation_id": OperationId::new(format!("archive-{version}")),
            "group_id": "g", "expected_group_version": version,
            "records": ids.iter().map(|id| json!({"record_id": id, "document": {"body": "alpha"}})).collect::<Vec<_>>(),
        });
        let replace_path = "/api/v1/index/c/group/replace";
        assert_eq!(namespace_api(&app, "POST", replace_path, "tenant", Some(replace(0, &["a", "b"]))).await.0, StatusCode::OK);
        let entry = service.catalog.collection_entry("tenant", "c").await.unwrap();
        let partition_path = root.join(entry.directory());
        let budget = entry.config.max_journal_bytes;
        drop(app);
        service.shutdown().wait().await.unwrap();

        let medium = tempfile::tempdir().unwrap();
        let backup = medium.path().join("base");
        RecordPartition::export_local_archive_base(&partition_path, &backup, budget).await.unwrap();
        RecordPartition::enroll_local_archive(&partition_path, &backup, medium.path(), budget, budget * 2, 2, false).await.unwrap();
        let service = Service::open_http(&root, std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
        let app = router(service.clone());
        let sdk = local::LocalEngine::from_test_service(service.clone());
        let request = GroupWithdrawal {
            operation_id: OperationId::new("archive-withdraw".into()),
            group_id: "g".into(), expected_group_version: 1, record_ids: vec!["b".into()],
        };
        let response = namespace_response(&app, "POST", "/api/v1/index/c/group/withdraw", "tenant",
            Some(serde_json::to_value(&request).unwrap())).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response.headers()[ERROR_CODE_HEADER], "group_withdrawal_unsupported");
        let body = axum::body::to_bytes(response.into_body(), MAX_RESPONSE).await.unwrap();
        let error: Value = serde_json::from_slice(&body).unwrap();
        drop(body);
        assert_eq!(error["code"], "group_withdrawal_unsupported");
        let error = sdk.withdraw_group("tenant", "c", request).await.unwrap_err();
        assert_eq!(error.code(), "group_withdrawal_unsupported");
        assert_eq!(sdk.get("tenant", "c", "b").await.unwrap().unwrap().version, 1);
        let (status, result) = namespace_api(&app, "POST", replace_path, "tenant", Some(replace(1, &["a"]))).await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result["receipt"]["seq"], 2);
        assert!(sdk.get("tenant", "c", "b").await.unwrap().is_none());
        drop((sdk, app));
        tokio::time::timeout(std::time::Duration::from_secs(10), service.shutdown().wait())
            .await.expect("archive test shutdown must drain HTTP body owners").unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn group_http_rejects_invalid_requests_conflicts_and_other_credentials() {
        let (service,path,headers)=setup().await;
        let app=router(service.clone());let key=headers["apikey"].to_str().unwrap();
        let request=json!({"operation_id":OperationId::new("group-invalid".into()),"group_id":"g","expected_group_version":0,
            "records":[{"record_id":"a","document":{"body":"alpha"}}]});
        let mut bad=request.clone();bad["records"][0].as_object_mut().unwrap().remove("document");
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/group/replace",key,Some(bad)).await.0,StatusCode::BAD_REQUEST);
        let mut bad=request.clone();bad["records"][0]["document"]=Value::Null;
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/group/replace",key,Some(bad)).await.0,StatusCode::BAD_REQUEST);
        let mut bad=request.clone();bad["records"][0]["operation_id"]=json!(OperationId::new("not-a-member-operation".into()));
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/group/replace",key,Some(bad)).await.0,StatusCode::BAD_REQUEST);
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/group/replace",key,Some(request.clone())).await.0,StatusCode::OK);
        let mut stale=request.clone();stale["operation_id"]=json!(OperationId::new("stale".into()));stale["records"][0]["record_id"]=json!("new");
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/group/replace",key,Some(stale)).await.0,StatusCode::CONFLICT);
        for (method,path,value) in [
            ("POST", "/api/v1/index/c/group/replace", Some(request.clone())),
            ("GET", "/api/v1/index/c/group?group_id=g", None),
            ("POST", "/api/v1/index/c/group/read", Some(json!({"group_ids":["g"]}))),
        ] {
            assert_eq!(namespace_api(&app,method,path,"other",value.clone()).await.0, StatusCode::FORBIDDEN);
            assert_eq!(tenant_api(&app,method,path,&STANDARD.encode([8;32]),value).await.0, StatusCode::UNAUTHORIZED);
        }
        let partition=service.record("tenant","c").await.unwrap();assert!(partition.get("new").await.unwrap().is_none());
        drop(partition);drop(app);service.shutdown().wait().await.unwrap();std::fs::remove_dir_all(path).unwrap();
    }
    #[cfg(feature = "fault-injection")]
    #[tokio::test]
    async fn cancelled_group_http_waiter_keeps_backup_and_generation_guards() {
        use tower::ServiceExt;
        use std::time::Duration;
        // Isolate the existing explicit fault hook from other test processes.
        if std::env::var_os("ANYSEEK_GROUP_HTTP_CANCEL_CHILD").is_none() {
            let temporary=tempfile::tempdir().unwrap();let pause=temporary.path().join("accepted.pause");
            std::fs::write(&pause,b"pause").unwrap();
            let status=std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact","server::record_service::tests::cancelled_group_http_waiter_keeps_backup_and_generation_guards","--nocapture"])
                .env("ANYSEEK_GROUP_HTTP_CANCEL_CHILD","1")
                .env("ANYSEEK_AUTHORIZED_PAUSE_COLLECTION","c")
                .env("ANYSEEK_AUTHORIZED_PAUSE_FILE",&pause).status().unwrap();
            assert!(status.success());return;
        }
        let pause=PathBuf::from(std::env::var_os("ANYSEEK_AUTHORIZED_PAUSE_FILE").unwrap());
        let (service,path,headers)=setup().await;let app=router(service.clone());
        let partition=service.record("tenant","c").await.unwrap();
        let request=json!({"operation_id":OperationId::new("cancel-group".into()),"group_id":"g","expected_group_version":0,
            "records":[{"record_id":"a","document":{"body":"alpha"}}]});
        let http=axum::http::Request::builder().method("POST").uri("/api/v1/index/c/group/replace")
            .header("apikey",headers["apikey"].clone()).header(TENANT_HEADER,"tenant").header("content-type","application/json")
            .body(Body::from(serde_json::to_vec(&request).unwrap())).unwrap();
        let caller=tokio::spawn(app.clone().oneshot(http));
        tokio::time::timeout(Duration::from_secs(5),async {
            while !pause.with_extension("started").exists(){tokio::task::yield_now().await;}
        }).await.unwrap();
        caller.abort();let _=caller.await;
        assert!(tokio::time::timeout(Duration::from_millis(30),service.write_gate.write()).await.is_err());
        let owner=service.clone();
        let mut deletion=tokio::spawn(async move {owner.catalog.execute(CatalogRequest{
            operation_id:OperationId::new("delete-after-group".into()),
            command:CatalogCommand::DeleteCollection{tenant_id:"tenant".into(),collection_id:"c".into()}}).await});
        assert!(tokio::time::timeout(Duration::from_millis(30),&mut deletion).await.is_err());
        std::fs::remove_file(&pause).unwrap();
        tokio::time::timeout(Duration::from_secs(10),deletion).await.unwrap().unwrap().unwrap();
        assert_eq!(partition.group_version("g").await.unwrap(),Some(1));
        assert!(partition.get("a").await.unwrap().is_some());
        drop(tokio::time::timeout(Duration::from_secs(5),service.write_gate.write()).await.unwrap());
        drop(partition);drop(app);service.shutdown().wait().await.unwrap();std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn batch_engine_boundary_keeps_plain_metadata() {
        let (service,path,headers)=setup().await;
        let app=router(service.clone());let key=headers["apikey"].to_str().unwrap();
        let partition=service.record("tenant","c").await.unwrap();
        #[cfg(feature="fault-injection")]
        let consumer_root=path.join(service.catalog.collection_entry("tenant","c").await.unwrap().directory());
        #[cfg(feature="fault-injection")]
        for lane in ["lexical","vector"] {
            std::fs::write(consumer_root.join(format!(".test-{lane}-consumer-pause")),b"pause").unwrap();
        }
        let write=json!({"operation_id":OperationId::new("plain-metadata".into()),"record_id":"a","expected":"Absent",
            "document":{"body":"alpha","document_id":"upstream","chunk_index":3,"source_id":"s","source_version":7,"system":{"kind":"source"}}});
        let replay_request: RecordWrite = serde_json::from_value(write.clone()).unwrap();
        let (status,result)=tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(json!({"writes":[write]}))).await;
        assert_eq!(status,StatusCode::OK);
        assert_eq!(result["results"][0]["code"],"applied");
        for system in [Value::Null,json!({"kind":"source"}),json!({"kind":"derived","evidence_refs":[]})] {
            let rejected=json!({"operation_id":OperationId::new("business-metadata".into()),"record_id":"rejected","expected":"Absent","document":{"body":"not committed"},"system":system});
            let (status,_)=tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(json!({"writes":[rejected]}))).await;
            assert_eq!(status,StatusCode::BAD_REQUEST);
        }
        assert_eq!(partition.committed_progress().await.committed_seq,Some(1));
        let original=partition.get("a").await.unwrap().unwrap();
        assert_eq!(original.document.unwrap()["source_version"],7);
        let schema=openapi_document();
        assert!(schema["components"]["schemas"].get("EvidenceRef").is_none());
        assert!(schema["components"]["schemas"]["RecordWrite"]["properties"].get("system").is_none());
        for route in ["evidence","entities","neighbors"] {
            assert!(schema["paths"].get(format!("/api/v1/index/{{id}}/{route}")).is_none());
            assert_eq!(tenant_api(&app,"POST",&format!("/api/v1/index/c/{route}"),key,Some(json!({}))).await.0,StatusCode::NOT_FOUND);
        }
        assert_eq!(tenant_api(&app,"GET","/api/v1/index/c/doc/a/status",key,None).await.0,StatusCode::OK);
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/query",key,Some(json!({"query":"alpha","relation_fusion":{}}))).await.0,StatusCode::BAD_REQUEST);
        #[cfg(feature="fault-injection")]
        tokio::time::timeout(std::time::Duration::from_secs(5),async {
            while !["lexical","vector"].iter().all(|lane|consumer_root.join(format!(".test-{lane}-consumer-started")).exists()) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }).await.expect("both owned consumers entered the pause");
        // The low-level synchronous replay joins both publication consumers.
        let owner=partition.clone();
        #[allow(unused_mut)]
        let mut replay=tokio::spawn(async move {owner.write(replay_request).await});
        #[cfg(feature="fault-injection")]
        {
            let blocked=tokio::time::timeout(std::time::Duration::from_millis(50),&mut replay).await.is_err();
            for lane in ["lexical","vector"] {std::fs::remove_file(consumer_root.join(format!(".test-{lane}-consumer-pause"))).unwrap();}
            assert!(blocked,"synchronous replay must join the paused consumers");
        }
        let receipt=tokio::time::timeout(std::time::Duration::from_secs(10),replay).await.unwrap().unwrap().unwrap();
        assert_eq!((receipt.seq,receipt.version),(1,1));
        assert_eq!(partition.committed_progress().await.committed_seq,Some(1));
        // Publication can precede private materialization and native writer exit.
        // Drain all service owners before removing their directory.
        drop(partition);drop(app);
        let mut shutdown=service.shutdown();
        tokio::time::timeout(std::time::Duration::from_secs(10),shutdown.wait()).await.unwrap().unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn collection_create_schema_matches_http() {
        let doc = openapi_document();
        let schemas = &doc["components"]["schemas"];
        let schema = &schemas["CollectionCreate"];
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(schema["required"], json!(["operation_id", "collection_id", "config"]));
        assert_eq!(schema["properties"]["embedding_space_id"]["type"], json!(["string", "null"]));
        assert_eq!(schema["properties"].as_object().unwrap().len(), 4);
        assert_eq!(schema["properties"]["collection_id"]["pattern"], "^[a-z][a-z0-9_-]{0,62}$");
        assert_eq!(schema["properties"]["collection_id"]["minLength"], 1);
        assert_eq!(schema["properties"]["collection_id"]["maxLength"], 63);
        assert_eq!(schema["properties"]["operation_id"]["$ref"], "#/components/schemas/OperationId");
        assert_eq!(schema["properties"]["config"]["$ref"], "#/components/schemas/CreateIndexRequest");

        let (service, path, headers) = setup().await;
        let app = router(service.clone());
        let key = headers["apikey"].to_str().unwrap();
        let request = |id: &str| json!({"operation_id":OperationId::new(format!("schema-{id}")),
            "collection_id":id,"config":{"index_name":"schema","schema":[{"field":"body","field_type":"Text"}]}});
        let created = tenant_api(&app, "POST", "/api/v1/index", key, Some(request("docs"))).await;
        assert_eq!(created.0, StatusCode::OK);
        let mut retry = request("docs");
        retry["embedding_space_id"] = Value::Null;
        assert_eq!(tenant_api(&app, "POST", "/api/v1/index", key, Some(retry)).await, created);
        let (status, details) = tenant_api(&app, "GET", "/api/v1/index/docs", key, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(details["limits"], json!({"max_journal_bytes": 256 * 1024 * 1024, "max_candidates": 10_000}));

        let mut retired = request("retired");
        retired["capacity_profile"] = json!("bounded_100k");
        assert_eq!(tenant_api(&app, "POST", "/api/v1/index", key, Some(retired)).await.0, StatusCode::BAD_REQUEST);
        for required in schema["required"].as_array().unwrap() {
            let mut body = request("missing"); body.as_object_mut().unwrap().remove(required.as_str().unwrap());
            assert_eq!(tenant_api(&app,"POST","/api/v1/index",key,Some(body)).await.0, StatusCode::BAD_REQUEST);
        }
        drop(app); drop(service); std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn collection_recreation_http_retries_and_captured_handles_keep_their_generation() {
        let (service, path, headers) = setup().await;
        let app = router(service.clone());
        let key = headers["apikey"].to_str().unwrap();
        let old = service.record("tenant", "c").await.unwrap();
        let command = json!({"operation_id":OperationId::new("write-once".into()),"record_id":"r","expected":"Absent","document":{"body":"old"}});
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(json!({"writes":[command.clone()]}))).await.0,StatusCode::OK);
        let request = json!({"query":"old", "fields":["body"]});
        let ready = namespace_response(&app, "POST", "/api/v1/index/c/query", "tenant", Some(request.clone())).await;
        assert_eq!(ready.status(), StatusCode::OK);
        let (prepared, output) = query_collection(
            &service, "tenant".into(), "c".into(), serde_json::from_value(request).unwrap(),
            diagnostics::new_id(), tokio::time::Instant::now() + service.request_timeout,
        ).await.unwrap();
        assert_eq!(prepared.unwrap().hits()[0].record.record_id, "r");
        let backup = json!({"operation_id":OperationId::new("same-backup".into())});
        let (status, before) = tenant_api(&app,"POST","/api/v1/index/c/backup",key,Some(backup.clone())).await;
        assert_eq!(status,StatusCode::OK);
        let delete = json!({"operation_id":OperationId::new("delete-old".into())});
        assert_eq!(tenant_api(&app,"DELETE","/api/v1/index/c",key,Some(delete.clone())).await.0,StatusCode::OK);
        let create = json!({"operation_id":OperationId::new("recreate".into()),"collection_id":"c","config":{"index_name":"test","schema":[{"field":"body","field_type":"Text"}]}});
        assert_eq!(tenant_api(&app,"POST","/api/v1/index",key,Some(create.clone())).await.0,StatusCode::OK);
        let current = service.record("tenant","c").await.unwrap();
        assert_ne!(old.generation,current.generation);
        assert!(matches!(output.deliver_after_publication(|| ()).await, Err(Error(StatusCode::FORBIDDEN, "unauthorized", _))));
        assert!(axum::body::to_bytes(ready.into_body(), MAX_RESPONSE).await.is_err());
        drop(output);
        assert!(service.catalog.authorized_generation("tenant".into(),"c".into(),old.generation,
            |_|async{panic!("old handle ran against replacement")}).await.is_err());
        let mut fresh = command.clone(); fresh["document"]["body"]=json!("new");
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(json!({"writes":[fresh]}))).await.0,StatusCode::OK);
        let (status, fresh) = tenant_api(&app, "POST", "/api/v1/index/c/query", key,
            Some(json!({"query":"new", "fields":["body"]}))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(fresh["count"], 1);
        let (status, after) = tenant_api(&app,"POST","/api/v1/index/c/backup",key,Some(backup)).await;
        assert_eq!(status,StatusCode::OK); assert_ne!(before["backup_id"],after["backup_id"]);
        // Replaying the old delete cannot remove the replacement from the live cache.
        assert_eq!(tenant_api(&app,"DELETE","/api/v1/index/c",key,Some(delete)).await.0,StatusCode::OK);
        assert_eq!(service.record("tenant","c").await.unwrap().generation,current.generation);
        assert_eq!(tenant_api(&app,"POST","/api/v1/index",key,Some(create)).await.0,StatusCode::OK);
        let original = json!({"operation_id":OperationId::new("create".into()),"collection_id":"c","config":{"index_name":"test","schema":[{"field":"body","field_type":"Text"}]}});
        assert_eq!(tenant_api(&app,"POST","/api/v1/index",key,Some(original)).await.0,StatusCode::BAD_REQUEST);
        assert_eq!(old.get("r").await.unwrap().unwrap().document.unwrap()["body"],"old");
        drop(current); drop(old); drop(app); drop(service);
        let service = Service::open_http(&path,std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret").await.unwrap();
        let p = service.record("tenant","c").await.unwrap();
        assert_eq!(p.get("r").await.unwrap().unwrap().document.unwrap()["body"],"new");
        drop(p);
        let app = router(service.clone());
        assert_eq!(tenant_api(&app,"DELETE","/api/v1/index/c",key,Some(json!({"operation_id":OperationId::new("delete-new".into())}))).await.0,StatusCode::OK);
        let restored = tenant_api(&app,"POST","/api/v1/restore",key,Some(json!({"operation_id":OperationId::new("restore-name".into()),"collection_id":"c","backup_id":before["backup_id"]}))).await;
        assert_eq!(restored.0,StatusCode::OK);
        let p = service.record("tenant","c").await.unwrap();
        assert_eq!(p.get("r").await.unwrap().unwrap().document.unwrap()["body"],"old");
        drop(p); drop(app); drop(service); std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn gateway_namespaces_isolate_same_names_and_backup_ownership_without_registration() {
        let(service,path,headers)=setup().await;let app=router(service.clone());
        let key=headers["apikey"].to_str().unwrap();
        for endpoint in ["/api/v1/tenants","/api/v1/apikey"] {
            for method in ["GET","POST","DELETE"] {
                let result=tenant_api(&app,method,endpoint,key,Some(json!({}))).await;
                assert_eq!(result.0,StatusCode::NOT_FOUND);
            }
        }
        assert_eq!(namespace_api(&app,"GET","/api/v1/index/c","other",None).await.0,StatusCode::FORBIDDEN);
        let create=json!({"collection_id":"c","config":{"index_name":"other","schema":[{"field":"body","field_type":"Text"}]},"operation_id":OperationId::new("create".into())});
        assert_eq!(namespace_api(&app,"POST","/api/v1/index","other",Some(create)).await.0,StatusCode::OK);
        let write=json!({"operation_id":OperationId::new("write".into()),"record_id":"r","expected":"Absent","document":{"body":"private"}});
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(json!({"writes":[write.clone()]}))).await.0,StatusCode::OK);
        assert_eq!(namespace_api(&app,"GET","/api/v1/index/c/doc/r","other",None).await.0,StatusCode::NOT_FOUND);
        assert_eq!(namespace_api(&app,"POST","/api/v1/index/c/batch","other",Some(json!({"writes":[write]}))).await.0,StatusCode::OK);
        let (status,backup)=tenant_api(&app,"POST","/api/v1/index/c/backup",key,Some(json!({"operation_id":OperationId::new("backup".into())}))).await;
        assert_eq!(status,StatusCode::OK);
        let restore=json!({"collection_id":"copy","backup_id":backup["backup_id"],"operation_id":OperationId::new("restore".into())});
        assert_eq!(namespace_api(&app,"POST","/api/v1/restore","other",Some(restore.clone())).await.0,StatusCode::FORBIDDEN);
        assert_eq!(tenant_api(&app,"POST","/api/v1/restore",key,Some(restore)).await.0,StatusCode::OK);
        assert_eq!(tenant_api(&app,"GET","/api/v1/index/copy/doc/r",key,None).await.0,StatusCode::OK);
        assert_eq!(namespace_api(&app,"GET","/api/v1/index/copy/doc/r","other",None).await.0,StatusCode::FORBIDDEN);
        assert_eq!(namespace_api(&app,"GET","/api/v1/index","other",None).await.1.as_array().unwrap().len(),1);
        drop(app);drop(service);std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn removed_document_upload_http_rejects_without_mutating_records() {
        use tower::ServiceExt;
        let (service,path,headers)=setup().await;
        let app=router(service.clone());let key=headers["apikey"].to_str().unwrap();
        let original=json!({"operation_id":OperationId::new("ordinary".into()),"record_id":"r","expected":"Absent","document":{"body":"alpha"}});
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(json!({"writes":[original]}))).await.0,StatusCode::OK);
        let removed=json!({"operation_id":OperationId::new("removed".into()),"record_id":"r","expected":{"Match":1},"document":null,"generation":{"action":"abort","generation_id":"g"}});
        assert_eq!(tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(json!({"writes":[removed]}))).await.0,StatusCode::BAD_REQUEST);
        let response=app.clone().oneshot(axum::http::Request::builder().uri("/api/v1/index/c/doc/r/generation").header("apikey",key).header(TENANT_HEADER,"tenant").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::NOT_FOUND);drop(response);
        let partition=service.record("tenant","c").await.unwrap();
        assert_eq!(partition.get("r").await.unwrap().unwrap().version,1);
        drop(partition);drop(app);drop(service);std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn http_batch_keeps_100_limit_rejections_and_visibility() {
        let (service,path,headers)=setup().await;
        let app=router(service.clone());
        let key=headers["apikey"].to_str().unwrap();
        let mut writes:Vec<_>=(0..100).map(|i|json!({"operation_id":OperationId::new(format!("sync-{i}")),
            "record_id":format!("r{i}"),"expected":"Absent","document":{"body":"alpha"}})).collect();
        writes[1]["record_id"]=json!("r0");
        writes[2]["record_id"]=json!("r0");
        writes[2]["expected"]=json!({"Match":1});
        writes[2]["document"]=json!({"body":"beta"});
        let body=json!({"writes":writes});
        let (code,result)=tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(body.clone())).await;
        assert_eq!(code,StatusCode::OK);
        assert_eq!(result["results"].as_array().unwrap().len(),100);
        assert_eq!(result["results"][1]["code"],"conflict");
        for (i,row) in result["results"].as_array().unwrap().iter().enumerate() {
            if i!=1 {assert_eq!(row["code"],"applied");}
        }
        assert_eq!(result["results"][2]["receipt"]["version"],2);
        let (code,found)=tenant_api(&app,"POST","/api/v1/index/c/query",key,Some(json!({"query":"beta","length":10}))).await;
        assert_eq!(code,StatusCode::OK);
        assert_eq!(found["hits"].as_array().unwrap().len(),1);
        let (_,progress)=tenant_api(&app,"GET","/api/v1/index/c/ingest",key,None).await;
        assert_eq!(progress["committed_seq"], 99);
        let (_,replay)=tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(body)).await;
        for i in 0..100 {
            if i!=1 {assert_eq!(replay["results"][i]["receipt"],result["results"][i]["receipt"]);}
        }
        // Cross multiple native-tail boundaries while later inputs depend on
        // earlier versions of the same identity. Regrouping must keep order and
        // original receipts, including after both indexes publish the suffix.
        let updates:Vec<_>=(0..100).map(|i|json!({"operation_id":OperationId::new(format!("boundary-{i}")),
            "record_id":"boundary","expected":if i==0 {json!("Absent")} else {json!({"Match":i})},
            "document":{"body":if i==99 {"terminal"} else {"superseded"}}})).collect();
        let body=json!({"writes":updates});
        let partition = service.record("tenant", "c").await.unwrap();
        let updated = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let (code, response) = tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(body.clone())).await;
                assert_eq!(code, StatusCode::OK);
                let results = response["results"].as_array().unwrap();
                if results.iter().all(|row| row["code"] == "applied") {
                    break response;
                }
                assert!(results.iter().all(|row| matches!(row["code"].as_str(), Some("applied" | "busy" | "conflict"))), "{response}");
                let seq = partition.committed_progress().await.committed_seq.unwrap();
                event_time_tests::wait_index_cut(&partition, seq).await;
                // Retry the original identities after tail rotation or maintenance.
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }).await.unwrap();
        for (i,row) in updated["results"].as_array().unwrap().iter().enumerate() {
            assert_eq!(row["code"],"applied");
            assert_eq!(row["receipt"]["version"],i+1);
            assert_eq!(row["receipt"]["seq"],100+i);
        }
        let (_,replayed)=tenant_api(&app,"POST","/api/v1/index/c/batch",key,Some(body)).await;
        assert_eq!(replayed,updated);
        for (query,count) in [("terminal",1),("superseded",0)] {
            let (code,found)=tenant_api(&app,"POST","/api/v1/index/c/query",key,Some(json!({"query":query,"length":10,"count":true}))).await;
            assert_eq!(code,StatusCode::OK);assert_eq!(found["count_total"],count);
        }
        event_time_tests::wait_index_cut(&partition, 199).await;
        drop(partition);
        drop(app);
        let mut shutdown=service.shutdown();
        tokio::time::timeout(std::time::Duration::from_secs(15),shutdown.wait()).await.unwrap().unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn batch_http_receipts_rejections_and_lookup() {
        use tower::ServiceExt;
        let (service,path,headers)=setup().await; let app=router(service.clone());
        let operation=OperationId::new("committed-http".into());
        let body=json!({"writes":[{"operation_id":operation,"record_id":"r","expected":"Absent","document":{"body":"alpha async"}}]});
        let make=|value:&Value| axum::http::Request::builder().method("POST").uri("/api/v1/index/c/batch")
            .header("apikey",headers["apikey"].clone()).header(TENANT_HEADER,"tenant").header("content-type","application/json").body(Body::from(serde_json::to_vec(value).unwrap())).unwrap();
        let response=app.clone().oneshot(make(&body)).await.unwrap(); assert_eq!(response.status(),StatusCode::OK);
        let value:Value=serde_json::from_slice(&axum::body::to_bytes(response.into_body(),MAX_RESPONSE).await.unwrap()).unwrap();
        assert_eq!(value["results"][0]["code"],"applied"); assert_eq!(value["results"][0]["receipt"]["seq"],1);
        let mut changed=body.clone(); changed["writes"][0]["document"]["body"]=json!("other");
        let conflict=app.clone().oneshot(make(&changed)).await.unwrap(); assert_eq!(conflict.status(),StatusCode::OK);
        let rejected:Value=serde_json::from_slice(&axum::body::to_bytes(conflict.into_body(),MAX_RESPONSE).await.unwrap()).unwrap();
        assert_eq!(rejected["results"][0]["code"],"conflict");
        let mut missing=body.clone(); missing["writes"][0].as_object_mut().unwrap().remove("document");
        let rejected=app.clone().oneshot(make(&missing)).await.unwrap(); assert_eq!(rejected.status(),StatusCode::BAD_REQUEST); drop(rejected);
        let partition=service.record("tenant","c").await.unwrap();
        // A synchronous exact replay joins the asynchronous consumers without creating another durable log.
        partition.write(serde_json::from_value(body["writes"][0].clone()).unwrap()).await.unwrap();
        drop(partition);
        let (code, info) = tenant_api(&app,"GET","/api/v1/index/c",headers["apikey"].to_str().unwrap(),None).await;
        assert_eq!(code,StatusCode::OK);
        assert_eq!(info["statistics"]["active_records"],1);
        assert!(info.get("indexed_doc_count").is_none() && info.get("committed_doc_count").is_none());
        let old_uri=format!("/api/v1/index/c/ingest/operation/{}/{}",operation.epoch,operation.nonce);
        let response=app.clone().oneshot(axum::http::Request::builder().uri(old_uri).header("apikey",headers["apikey"].clone()).header(TENANT_HEADER,"tenant").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::NOT_FOUND);drop(response);
        let retired = axum::http::Request::builder().method("POST").uri("/api/v1/index/c/ingest")
            .header("apikey",headers["apikey"].clone()).header(TENANT_HEADER,"tenant")
            .body(Body::empty()).unwrap();
        let response = app.clone().oneshot(retired).await.unwrap();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        drop(response);
        let uri=format!("/api/v1/index/c/operation/{}/{}",operation.epoch,operation.nonce);
        let response=app.oneshot(axum::http::Request::builder().uri(uri).header("apikey",headers["apikey"].clone()).header(TENANT_HEADER,"tenant").body(Body::empty()).unwrap()).await.unwrap(); assert_eq!(response.status(),StatusCode::OK);
        let status:Value=serde_json::from_slice(&axum::body::to_bytes(response.into_body(),MAX_RESPONSE).await.unwrap()).unwrap(); assert_eq!(status["receipt"]["record_id"],"r");
        service.shutdown().wait().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn service_credentials_and_namespace_are_checked_before_request_body() {
        use tower::ServiceExt;
        struct NeverRead;
        impl http_body::Body for NeverRead {
            type Data=Bytes;type Error=std::io::Error;
            fn poll_frame(self:Pin<&mut Self>,_:&mut Context<'_>)->Poll<Option<Result<http_body::Frame<Bytes>,Self::Error>>> {
                panic!("invalid credentials or namespace must reject before body polling")
            }
        }
        let(service,path,headers)=setup().await;let app=router(service.clone());
        let valid=headers["apikey"].to_str().unwrap();let invalid=STANDARD.encode([8;32]);
        for (key,tenant,duplicate,expected) in [
            (valid,None,false,StatusCode::BAD_REQUEST),
            (invalid.as_str(),Some("tenant"),false,StatusCode::UNAUTHORIZED),
            (valid,Some("../tenant"),false,StatusCode::BAD_REQUEST),
            (valid,Some("tenant"),true,StatusCode::BAD_REQUEST),
        ] {
            let mut request=axum::http::Request::builder().method("POST").uri("/api/v1/index/c/batch").header("apikey",key);
            if let Some(tenant)=tenant {request=request.header(TENANT_HEADER,tenant);}
            if duplicate {request=request.header(TENANT_HEADER,"other");}
            let response=app.clone().oneshot(request.body(Body::new(NeverRead)).unwrap()).await.unwrap();
            assert_eq!(response.status(),expected);
        }
        let response=app.clone().oneshot(axum::http::Request::builder().uri("/api/v1/index/c")
            .header(TENANT_HEADER,"tenant").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::UNAUTHORIZED);
        drop(app);drop(service);std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn live_validates_supplied_service_credentials_and_accepts_uuid_namespaces() {
        use tower::ServiceExt;
        let(service,path,headers)=setup().await; let app=router(service.clone());
        let invalid=STANDARD.encode([8;32]);
        for (key, expected) in [(None,StatusCode::OK),(Some(headers["apikey"].to_str().unwrap()),StatusCode::OK),(Some(invalid.as_str()),StatusCode::UNAUTHORIZED)] {
            let mut req=axum::http::Request::builder().uri("/api/v1/live");
            if let Some(key)=key {req=req.header("apikey",key);}
            assert_eq!(app.clone().oneshot(req.body(Body::empty()).unwrap()).await.unwrap().status(),expected);
        }
        let mut scoped=headers.clone(); scoped.insert(TENANT_HEADER,"12345678-1234-4234-8234-123456789012".parse().unwrap());
        let create=json!({"operation_id":OperationId::new("uuid-create".into()),"collection_id":"ws_12345678123442348234123456789012","config":{"index_name":"test","schema":[{"field":"body","field_type":"Text"}]}});
        create_collection(State(service.clone()),scoped.clone(),serde_json::to_vec(&create).unwrap().into()).await.unwrap();
        let list=list_collections(State(service.clone()),scoped).await.unwrap();
        assert_eq!(list.status(),StatusCode::OK);
        drop(list);drop(app);drop(service);std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn admitted_namespace_is_not_rebound_by_handler_headers() {
        let(service,path,headers)=setup().await;
        let error=AUTHENTICATED.scope("other".into(), info(State(service.clone()),headers,Path("c".into()))).await.unwrap_err();
        assert_eq!(error.0,StatusCode::FORBIDDEN);
        drop(service);std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(feature = "fault-injection")]
    #[tokio::test]
    async fn query_body_stops_after_background_index_failure() {
        use http_body::Body as _;
        use std::time::Duration;

        let (service, path, _) = setup().await;
        let record = service.record("tenant", "c").await.unwrap();
        seed_existing_point(&record).await;
        let app = router(service.clone());
        let query = json!({"query":"existing","fields":["body"]});
        let response = namespace_response(&app, "POST", "/api/v1/index/c/query",
            "tenant", Some(query.clone())).await;
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();

        let root = path.join(service.catalog.collection_entry("tenant", "c").await.unwrap().directory());
        let pause = root.join(".test-lexical-consumer-pause");
        std::fs::write(&pause, b"pause").unwrap();
        let write = json!({"writes":[{
            "operation_id": OperationId::new("failed-after-query".into()),
            "record_id": "later", "expected": "Absent", "document": {"body":"existing"}
        }]});
        let (status, result) = namespace_api(&app, "POST", "/api/v1/index/c/batch",
            "tenant", Some(write)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["results"][0]["code"], "applied");
        std::fs::write(root.join(".test-lexical-consumer-fail"), b"fail").unwrap();
        std::fs::remove_file(pause).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while record.committed_progress().await.index_error.is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.unwrap();

        let (status, error) = namespace_api(&app, "POST", "/api/v1/index/c/query", "tenant", Some(query)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error["code"], "recovery_required");
        let rejected = matches!(
            std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await,
            Some(Err(_)),
        );
        let ended = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await.is_none();
        drop((body, record, app));
        tokio::time::timeout(Duration::from_secs(5), service.shutdown().wait()).await.unwrap().unwrap();
        std::fs::remove_dir_all(path).unwrap();
        assert!(rejected, "prepared query frame escaped after the index failure");
        assert!(ended, "failed body must end after the error");
    }

    #[cfg(feature = "fault-injection")]
    #[tokio::test]
    async fn service_data_fence_preserves_persistence_errors() {
        use http_body::Body as _;
        use tower::ServiceExt;
        // Isolate the existing fault environment from parallel service tests.
        if std::env::var_os("ANYSEEK_SERVICE_FENCE_CHILD").is_none() {
            for count in [1,2] {
                let output=std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact","server::record_service::tests::service_data_fence_preserves_persistence_errors","--nocapture"])
                    .env("ANYSEEK_SERVICE_FENCE_CHILD",count.to_string())
                    .env("ANYSEEK_RECORD_FAULT_NONCE","service-fence-failure")
                    .env("ANYSEEK_RECORD_FAULT","after_durable")
                    .output().unwrap();
                assert!(output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"),"{output:?}");
            }
            return;
        }
        let count:usize=std::env::var("ANYSEEK_SERVICE_FENCE_CHILD").unwrap().parse().unwrap();
        assert!(matches!(count,1|2));
        let (service,path,headers)=setup().await;
        let record=service.record("tenant","c").await.unwrap();
        seed_existing_point(&record).await;
        let data=record.output_permit_after_publication().await.unwrap();
        assert!(data.deliver(||()).is_ok());
        let app = router(service.clone());
        let query = json!({"query":"existing"});
        let query_body = namespace_response(&app, "POST", "/api/v1/index/c/query", "tenant", Some(query.clone())).await;
        assert_eq!(query_body.status(), StatusCode::OK);
        let prepared_bodies=[
            protected_data(Ok(json!({"body":"must not escape"})),Some(data.clone())).unwrap().into_body(),
            protected_data::<Value>(Err(bad("ordinary error")),Some(data.clone())).unwrap().into_body(),
            query_body.into_body(),
        ];
        let mut request=json!({"writes":[
            {"operation_id":OperationId::new("service-fence-failure".into()),"record_id":"r","expected":"Absent","document":{"body":"alpha"}},
            {"operation_id":OperationId::new("service-fence-tail".into()),"record_id":"s","expected":"Absent","document":{"body":"beta"}}
        ]});
        request["writes"].as_array_mut().unwrap().truncate(count);
        let response=batch(State(service.clone()),headers.clone(),Path("c".into()),serde_json::to_vec(&request).unwrap().into()).await.unwrap();
        let value:Value=serde_json::from_slice(&axum::body::to_bytes(response.into_body(),4096).await.unwrap()).unwrap();
        assert_eq!(value["results"].as_array().unwrap().len(),count);
        assert!(value["results"].as_array().unwrap().iter().all(|r|r["code"]=="durable_pending"));
        assert_eq!(data.deliver(||()),Err(RecordError::RecoveryRequired));
        assert!(matches!(record.output_permit_after_publication().await,Err(RecordError::RecoveryRequired)));
        assert_eq!(data.deliver_after_publication(||()).await,Err(RecordError::RecoveryRequired));
        assert!(matches!(record.output_permit(),Err(RecordError::RecoveryRequired)));
        let response = app.clone().oneshot(existing_point_request(&headers)).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let value: Value = serde_json::from_slice(&axum::body::to_bytes(response.into_body(), MAX_RESPONSE).await.unwrap()).unwrap();
        assert_eq!(value["code"], "recovery_required");
        assert!(value.get("document").is_none());
        let (status, body) = namespace_api(&app, "POST", "/api/v1/index/c/query", "tenant", Some(query)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["code"], "recovery_required");
        let sdk = local::LocalEngine::from_test_service(service.clone());
        assert_eq!(sdk.get("tenant", "c", "existing").await.unwrap_err().code(), "recovery_required");
        drop(sdk);
        assert!(protected_data(Ok(json!({"body":"must not escape"})),Some(data.clone())).is_err());
        assert!(protected_data::<Value>(Err(bad("ordinary error")),Some(data.clone())).is_err());
        for mut body in prepared_bodies {
            assert!(matches!(std::future::poll_fn(|cx|Pin::new(&mut body).poll_frame(cx)).await,Some(Err(_))));
        }
        for error in [RecordError::DurablePending(1 + count as u64),RecordError::OutcomeUnknown("injected".into())] {
            let response=protected_data::<Value>(Err(error.clone().into()),Some(data.clone())).unwrap();
            assert_eq!(response.status(),StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(response.headers()[ERROR_CODE_HEADER], Error::from(error.clone()).1);
            let value:Value=serde_json::from_slice(&axum::body::to_bytes(response.into_body(),4096).await.unwrap()).unwrap();
            assert_eq!(value["code"],Error::from(error.clone()).1); assert_eq!(value.as_object().unwrap().len(),2);
            let mut body=protected_data::<Value>(Err(error.into()),Some(data.clone())).unwrap().into_body();
            assert!(matches!(std::future::poll_fn(|cx|Pin::new(&mut body).poll_frame(cx)).await,Some(Ok(_))));
        }
        drop(app);
        drop(data);
        drop(record);
        service.shutdown().wait().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(feature = "fault-injection")]
    async fn seed_existing_point(record: &RecordPartition) {
        let write = serde_json::from_value(json!({
            "operation_id": OperationId::new("seed-get".into()),
            "record_id": "existing",
            "expected": "Absent",
            "document": {"body": "existing"}
        })).unwrap();
        record.write(write).await.unwrap();
    }

    #[cfg(feature = "fault-injection")]
    fn existing_point_request(headers: &HeaderMap) -> axum::http::Request<Body> {
        axum::http::Request::builder()
            .uri("/api/v1/index/c/doc/existing?fields=body")
            .header("apikey", headers["apikey"].clone())
            .header(TENANT_HEADER, "tenant")
            .body(Body::empty())
            .unwrap()
    }

    #[cfg(feature = "fault-injection")]
    #[tokio::test]
    async fn service_query_and_point_headers_and_body_wait_for_publication() {
        use tower::ServiceExt;
        use http_body::Body as _;
        let (service, path, headers) = setup().await;
        let entry = service.catalog.collection_entry("tenant", "c").await.unwrap();
        let root = path.join(entry.directory());
        let record = service.record("tenant", "c").await.unwrap();
        seed_existing_point(&record).await;
        let app = router(service.clone());
        let make_query = || axum::http::Request::builder().method("POST").uri("/api/v1/index/c/query")
            .header("apikey", headers["apikey"].clone()).header(TENANT_HEADER,"tenant").header("content-type", "application/json")
            .body(Body::from(r#"{"query":"alpha"}"#)).unwrap();
        let prepared = app.clone().oneshot(make_query()).await.unwrap();
        let mut body = prepared.into_body();
        let mut abandoned = app.clone().oneshot(make_query()).await.unwrap().into_body();
        let prepared_point = app.clone().oneshot(existing_point_request(&headers)).await.unwrap();
        assert_eq!(prepared_point.status(), StatusCode::OK);
        let mut point_body = prepared_point.into_body();
        let pause = root.join(".test-lexical-consumer-pause");
        std::fs::write(&pause, b"pause").unwrap();
        let owner = record.clone();
        let writer = tokio::spawn(async move {
            owner.write_batch(&serde_json::from_value::<Vec<RecordWrite>>(json!([
                {"operation_id":OperationId::new("wait-a".into()),"record_id":"a","expected":"Absent","document":{"body":"alpha"}},
                {"operation_id":OperationId::new("wait-b".into()),"record_id":"b","expected":"Absent","document":{"body":"alpha"}}
            ])).unwrap()).await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !root.join(".test-lexical-consumer-started").exists() { tokio::task::yield_now().await; }
        }).await.unwrap();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20),
            std::future::poll_fn(|cx|Pin::new(&mut body).poll_frame(cx))).await.is_err());
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20),
            std::future::poll_fn(|cx|Pin::new(&mut abandoned).poll_frame(cx))).await.is_err());
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20),
            std::future::poll_fn(|cx|Pin::new(&mut point_body).poll_frame(cx))).await.is_err());
        drop(abandoned);
        assert!(!writer.is_finished());
        let mut reader = tokio::spawn(app.clone().oneshot(make_query()));
        let mut point = tokio::spawn(app.oneshot(existing_point_request(&headers)));
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), &mut reader).await.is_err());
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), &mut point).await.is_err());
        std::fs::remove_file(pause).unwrap();
        assert!(tokio::time::timeout(std::time::Duration::from_secs(5), writer).await.unwrap().unwrap().unwrap().stop.is_none(),
            "an unpolled body must not retain the publication mutex");
        // The old complete response is allowed after successful publication;
        // a new response observes the two newly published records.
        assert!(std::future::poll_fn(|cx|Pin::new(&mut body).poll_frame(cx)).await.unwrap().is_ok());
        assert!(std::future::poll_fn(|cx|Pin::new(&mut body).poll_frame(cx)).await.is_none());
        let response = reader.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let value: Value = serde_json::from_slice(&axum::body::to_bytes(response.into_body(), MAX_RESPONSE).await.unwrap()).unwrap();
        assert_eq!(value["count"], 2);
        let response = point.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        for body in [point_body, response.into_body()] {
            let value: Value = serde_json::from_slice(&axum::body::to_bytes(body, MAX_RESPONSE).await.unwrap()).unwrap();
            assert_eq!(value["record_id"], "existing");
            assert_eq!(value["version"], 1);
            assert_eq!(value["document"], json!({"body":"existing"}));
        }
        drop(body); drop(record);
        service.shutdown().wait().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }

    #[cfg(feature = "fault-injection")]
    #[tokio::test]
    async fn service_publication_waits_share_original_request_deadline() {
        use tower::ServiceExt;
        use http_body::Body as _;
        use std::time::Duration;
        for stage in ["header", "body", "late-body", "point"] {
            let (mut service, path, headers) = setup().await;
            Arc::get_mut(&mut service).unwrap().request_timeout = Duration::from_millis(50);
            let entry = service.catalog.collection_entry("tenant", "c").await.unwrap();
            let root = path.join(entry.directory());
            let record = service.record("tenant", "c").await.unwrap();
            if stage == "point" {
                seed_existing_point(&record).await;
            }
            let data = record.output_permit_after_publication().await.unwrap();
            let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let app = if stage == "header" {
                let entered = entered.clone();
                // Return an already captured result while publication is paused.
                // This isolates the header gate from handler/engine waiting and
                // uses exactly the production middleware stack.
                service_layers(Router::new().route("/api/v1/index/{id}/query", post(move || {
                    let data = data.clone();
                    let entered = entered.clone();
                    async move {
                        entered.store(true, std::sync::atomic::Ordering::Release);
                        encode_data_response(Ok(json!({"body":"must not escape"})), Some(TransportData::Record(data))).unwrap()
                    }
                })), service.clone())
            } else { router(service.clone()) };
            let make_query = || axum::http::Request::builder().method("POST").uri("/api/v1/index/c/query")
                .header("apikey", headers["apikey"].clone()).header(TENANT_HEADER,"tenant").header("content-type", "application/json")
                .body(Body::from(r#"{"query":"alpha"}"#)).unwrap();
            let mut body = if matches!(stage, "body" | "late-body") {
                Some(app.clone().oneshot(make_query()).await.unwrap().into_body())
            } else { None };
            let pause = root.join(".test-lexical-consumer-pause");
            std::fs::write(&pause, b"pause").unwrap();
            let owner = record.clone();
            let writer = tokio::spawn(async move {
                owner.write_batch(&serde_json::from_value::<Vec<RecordWrite>>(json!([
                    {"operation_id":OperationId::new("deadline-a".into()),"record_id":"a","expected":"Absent","document":{"body":"alpha"}},
                    {"operation_id":OperationId::new("deadline-b".into()),"record_id":"b","expected":"Absent","document":{"body":"alpha"}}
                ])).unwrap()).await
            });
            tokio::time::timeout(Duration::from_secs(5), async {
                while !root.join(".test-lexical-consumer-started").exists() { tokio::task::yield_now().await; }
            }).await.unwrap();
            if matches!(stage, "header" | "point") {
                let request = if stage == "point" { existing_point_request(&headers) } else { make_query() };
                let response = tokio::time::timeout(Duration::from_millis(500), app.clone().oneshot(request)).await.unwrap().unwrap();
                if stage == "header" { assert!(entered.load(std::sync::atomic::Ordering::Acquire)); }
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
                let value: Value = serde_json::from_slice(&axum::body::to_bytes(response.into_body(), MAX_RESPONSE).await.unwrap()).unwrap();
                assert_eq!(value["code"], "outcome_unknown");
            } else {
                let body = body.as_mut().unwrap();
                let error = if stage == "late-body" {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    // No new budget may start when hyper first polls the body.
                    match futures::poll!(std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx))) {
                        Poll::Ready(Some(Err(error))) => error,
                        _ => panic!("expired publication wait must fail on the first poll"),
                    }
                } else {
                    tokio::time::timeout(Duration::from_millis(500),
                        std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx))).await.unwrap().unwrap().unwrap_err()
                };
                let mut source: &(dyn std::error::Error + 'static) = &error;
                let io_error = loop {
                    if let Some(error) = source.downcast_ref::<std::io::Error>() { break error; }
                    source = source.source().expect("transport error must retain its I/O cause");
                };
                assert_eq!(io_error.kind(), std::io::ErrorKind::TimedOut);
                assert!(std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await.is_none());
            }
            drop(body);
            assert!(!writer.is_finished(), "response timeout must not cancel the durable writer");
            std::fs::remove_file(pause).unwrap();
            assert!(tokio::time::timeout(Duration::from_secs(5), writer).await.unwrap().unwrap().unwrap().stop.is_none());
            let progress = record.committed_progress().await;
            assert_eq!(progress.committed_seq, Some(if stage == "point" { 3 } else { 2 }));
            assert!(!progress.recovery_required && progress.index_error.is_none());
            drop(record); drop(app);
            tokio::time::timeout(Duration::from_secs(5), service.shutdown().wait()).await.unwrap().unwrap();
            std::fs::remove_dir_all(path).unwrap();
        }
    }

    #[tokio::test]
    async fn queued_query_headers_deliver_after_catalog_unlock_and_release_slots() {
        const WAITERS: usize = 4;
        const COLLECTION_SLOTS: usize = 16;
        let (service, path, _) = setup().await;
        let app = router(service.clone());
        let row = json!({"operation_id": OperationId::new("catalog-handoff".into()),
            "record_id": "r", "expected": "Absent", "document": {"body": "alpha"}});
        assert_eq!(namespace_api(&app, "POST", "/api/v1/index/c/batch", "tenant",
            Some(json!({"writes": [row]}))).await.0, StatusCode::OK);

        let (prepared, mut captured) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let gated = service_layers(Router::new()
            .route("/api/v1/index/{id}/query", post(query))
            .layer(axum::middleware::from_fn({
                let prepared = prepared.clone();
                let release = release.clone();
                move |request: axum::extract::Request, next: axum::middleware::Next| {
                    let prepared = prepared.clone();
                    let release = release.clone();
                    async move {
                        let response = next.run(request).await;
                        assert_eq!(response.status(), StatusCode::OK);
                        // Stop the real responses after query execution and before the header gate.
                        prepared.send(()).unwrap();
                        release.acquire().await.unwrap().forget();
                        response
                    }
                }
            })), service.clone());
        let entry = service.catalog.collection_entry("tenant", "c").await.unwrap();
        let catalog = service.catalog.frame_generation("tenant", "c", entry.generation).unwrap();
        let subject = format!("collection:{}", entry.scope());
        let admit = || service.resources.admit(subject.clone(), anyseek::resources::Lane::Foreground, 0);
        let mut requests = Vec::with_capacity(WAITERS);
        for _ in 0..WAITERS {
            let mut request = Box::pin(namespace_response(&gated, "POST", "/api/v1/index/c/query",
                "tenant", Some(json!({"query": "alpha"}))));
            tokio::select! {
                captured = captured.recv() => assert!(captured.is_some()),
                response = &mut request => panic!("query exited before the test gate with {}", response.status()),
            }
            requests.push(request);
        }

        let fillers: Vec<_> = (WAITERS..COLLECTION_SLOTS).map(|_| admit().unwrap()).collect();
        let held = catalog.try_pin().unwrap().unwrap();
        release.add_permits(WAITERS);
        {
            let mut headers = std::pin::pin!(futures::future::join_all(&mut requests));
            assert!(futures::poll!(&mut headers).is_pending());
        }
        assert!(admit().is_err(), "the queued responses own the remaining foreground slots");

        // Dropping a response still waiting for Catalog must release its slot.
        drop(requests.pop().unwrap());
        let spare = admit().expect("the cancelled header waiter returned its slot");
        assert!(admit().is_err());
        drop(spare);

        drop(held);
        let responses = {
            let mut headers = std::pin::pin!(futures::future::join_all(&mut requests));
            // Poll in a fixed order on one task. Each released Catalog permit goes
            // to the next waiter. Releasing it before handoff can cycle indefinitely.
            let mut completed = None;
            for _ in 0..WAITERS {
                if let Poll::Ready(responses) = futures::poll!(&mut headers) {
                    completed = Some(responses);
                    break;
                }
            }
            completed.expect("queued headers must make progress once Catalog is unlocked")
        };
        for response in responses {
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), MAX_RESPONSE).await.unwrap();
            let value: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(value["count"], 1);
        }
        drop(fillers);
        let slots: Vec<_> = (0..COLLECTION_SLOTS).map(|_| admit().unwrap()).collect();
        assert!(admit().is_err());
        drop((slots, requests));
        drop((gated, app));
        service.shutdown().wait().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn ordinary_query_body_rejects_expired_deadline_without_pending_publication() {
        use http_body::Body as _;
        let (service, path, _) = setup().await;
        let app = router(service.clone());
        let row = json!({"operation_id":OperationId::new("write-before-query".into()), "record_id":"r",
            "expected":"Absent", "document":{"body":"alpha"}});
        assert_eq!(namespace_api(&app, "POST", "/api/v1/index/c/batch", "tenant",
            Some(json!({"writes":[row]}))).await.0, StatusCode::OK);
        let query = json!({"query":"alpha"});
        let ready = namespace_response(&app, "POST", "/api/v1/index/c/query", "tenant", Some(query)).await;
        assert_eq!(ready.status(), StatusCode::OK);
        let mut body = ready.into_body();

        tokio::time::pause();
        tokio::time::advance(service.request_timeout).await;
        let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx));
        assert!(matches!(futures::poll!(frame), Poll::Ready(Some(Err(_)))));
        assert!(std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await.is_none());
        tokio::time::resume();

        drop((body, app));
        service.shutdown().wait().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn service_unconsumed_bodies_retain_request_admission() {
        use tower::ServiceExt;
        let (service, path, _) = setup().await;
        let app = router(service.clone());
        let mut responses = Vec::new();
        for _ in 0..8 {
            let response = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .uri("/api/v1/live")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            responses.push(response);
        }
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v1/live")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        drop(response);
        drop(responses);
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v1/live")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        drop(response);
        drop(app);
        drop(service);
        std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn service_hot_collection_aliases_share_quota_and_control_bypasses_workflow_lock() {
        use tower::ServiceExt;
        use http_body::Body as _;
        let (service, path, tenant) = setup().await;
        let master=master_headers();
        let create = json!({"operation_id":OperationId::new("create-d".into()),"collection_id":"d","config":{"index_name":"other","schema":[{"field":"body","field_type":"Text"}]}});
        drop(create_collection(State(service.clone()), tenant.clone(), serde_json::to_vec(&create).unwrap().into()).await.unwrap());
        let app = router(service.clone());
        let key = master_headers()["apikey"].to_str().unwrap().to_owned();
        let mut slow = Vec::new();
        for id in ["c", "%63"].into_iter().cycle().take(16) {
            let response = app.clone().oneshot(axum::http::Request::builder()
                .uri(format!("/api/v1/index/{id}")).header("apikey", &key).header(TENANT_HEADER,"tenant").body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK); slow.push(response);
        }
        struct NeverRead;
        impl http_body::Body for NeverRead {
            type Data = Bytes; type Error = std::io::Error;
            fn poll_frame(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
                panic!("quota refusal must precede request body consumption")
            }
        }
        let refused = app.clone().oneshot(axum::http::Request::builder().method("POST")
            .uri("/api/v1/index/%63/batch").header("apikey", &key).header(TENANT_HEADER,"tenant").body(Body::new(NeverRead)).unwrap()).await.unwrap();
        assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
        let other = app.clone().oneshot(axum::http::Request::builder().uri("/api/v1/index/d")
            .header("apikey", tenant["apikey"].clone()).header(TENANT_HEADER,"tenant").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(other.status(), StatusCode::OK); drop(other);
        // Receipt lookup keeps an independent control lane while data output and
        // the long-running service workflow retain their own resources.
        let workflow = service.control.lock().await;
        let operation=OperationId::new("lookup".into());
        let lookup=tokio::time::timeout(std::time::Duration::from_secs(2),app.clone().oneshot(axum::http::Request::builder()
            .uri(format!("/api/v1/catalog/operation/{}/{}",operation.epoch,operation.nonce))
            .header("apikey",master["apikey"].clone()).body(Body::empty()).unwrap())).await.unwrap().unwrap();
        assert_eq!(lookup.status(),StatusCode::OK);drop(lookup);drop(workflow);
        for response in slow {
            let mut body = response.into_body();
            assert!(std::future::poll_fn(|cx|Pin::new(&mut body).poll_frame(cx)).await.unwrap().is_ok());
        }
        assert_eq!(service.record("tenant", "c").await.unwrap().statistics().await.unwrap().visible_seq, 0);
        drop(app); drop(service); std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn service_transport_frame_retains_quota_after_body_drop() {
        use tower::ServiceExt;
        use http_body::Body as _;
        let (service,path,_) = setup().await;
        let app = router(service.clone());
        let mut frames = Vec::new();
        for _ in 0..8 {
            let response = app.clone().oneshot(axum::http::Request::builder().uri("/api/v1/live").body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(),StatusCode::OK);
            let mut body = response.into_body();
            frames.push(std::future::poll_fn(|cx|Pin::new(&mut body).poll_frame(cx)).await.unwrap().unwrap().into_data().unwrap());
            drop(body);
        }
        let response = app.clone().oneshot(axum::http::Request::builder().uri("/api/v1/live").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::TOO_MANY_REQUESTS); drop(response);
        drop(frames);
        let response = app.clone().oneshot(axum::http::Request::builder().uri("/api/v1/live").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK); drop(response);
        drop(app);drop(service);std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn service_owned_response_retains_scope_before_middleware_handoff() {
        use http_body::Body as _;
        let (service,path,headers) = setup().await;
        let p = service.record("tenant", "c").await.unwrap();
        let request: RecordWrite = serde_json::from_value(json!({
            "operation_id":OperationId::new("query-owner".into()), "record_id":"r", "expected":"Absent",
            "document":{"body":"x".repeat(256 * 1024)}
        })).unwrap();
        p.write(request).await.unwrap();
        let governor = Arc::new(Governor::default());
        let scope = governor.admit("a".into(),anyseek::resources::Lane::Foreground,508 * 1024 * 1024).unwrap();
        let deadline = tokio::time::Instant::now() + service.request_timeout;
        let full = scope.clone().run(REQUEST_DEADLINE.scope(deadline,
            query(State(service.clone()), headers.clone(), Path("c".into()),
                serde_json::to_vec(&json!({"query":""})).unwrap().into()))).await.unwrap();
        assert_eq!(full.status(), StatusCode::TOO_MANY_REQUESTS);
        drop(full);
        let response = scope.run(REQUEST_DEADLINE.scope(deadline,
            query(State(service.clone()), headers, Path("c".into()),
                serde_json::to_vec(&json!({"query":"", "fields":["missing"]})).unwrap().into()))).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut others = Vec::new();
        for _ in 0..15 { others.push(governor.admit("a".into(),anyseek::resources::Lane::Foreground,0).unwrap()); }
        assert!(governor.admit("a".into(),anyseek::resources::Lane::Foreground,0).is_err());
        let mut body = response.into_body();
        let bytes = std::future::poll_fn(|cx|Pin::new(&mut body).poll_frame(cx)).await.unwrap().unwrap().into_data().unwrap();
        drop(body);
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["hits"][0]["record"]["document"], json!({}));
        assert!(governor.admit("a".into(),anyseek::resources::Lane::Foreground,0).is_err());
        drop(bytes);
        assert!(governor.admit("a".into(),anyseek::resources::Lane::Foreground,0).is_ok());
        drop(others);
        drop(p);
        service.shutdown().wait().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }
    #[tokio::test]
    async fn service_admission_wait_is_inside_request_deadline_and_never_reads_body() {
        use tower::ServiceExt;
        let (mut service,path,headers) = setup().await;
        Arc::get_mut(&mut service).unwrap().request_timeout = std::time::Duration::from_millis(50);
        let app = router(service.clone());
        let (reached, release) = service.cold.test.preflight.pause_next();
        struct NeverRead;
        impl http_body::Body for NeverRead {
            type Data = Bytes; type Error = std::io::Error;
            fn poll_frame(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
                panic!("timed-out admission must never consume a body")
            }
        }
        let request = axum::http::Request::builder().method("POST").uri("/api/v1/index/c/batch")
            .header("apikey",headers["apikey"].clone()).header(TENANT_HEADER,"tenant").body(Body::new(NeverRead)).unwrap();
        let response = tokio::time::timeout(std::time::Duration::from_secs(2), app.clone().oneshot(request)).await.unwrap().unwrap();
        assert_eq!(response.status(),StatusCode::TOO_MANY_REQUESTS);
        reached.await.unwrap();
        drop(response);drop(release);
        let request = axum::http::Request::builder().uri("/api/v1/index/c")
            .header("apikey",headers["apikey"].clone()).header(TENANT_HEADER,"tenant").body(Body::empty()).unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK);drop(response);
        assert_eq!(service.record("tenant", "c").await.unwrap().statistics().await.unwrap().visible_seq,0);
        drop(app);drop(service);std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn service_internal_ids_cannot_be_reserved_by_clients_or_overflow() {
        let (service, path, headers) = setup().await;
        for (id, nonce) in [
            ("victim".to_string(), "activate:victim"),
            ("x".repeat(63), "long-id"),
        ] {
            let body = json!({"operation_id":OperationId::new(nonce.into()),"collection_id":id,"config":{"index_name":"test","schema":[{"field":"body","field_type":"Text"}]}});
            create_collection(
                State(service.clone()),
                headers.clone(),
                serde_json::to_vec(&body).unwrap().into(),
            )
            .await
            .unwrap();
        }
        let body = json!({"operation_id":OperationId::new("sys:reserved".into()),"collection_id":"reserved","config":{"index_name":"test","schema":[{"field":"body","field_type":"Text"}]}});
        assert_eq!(
            create_collection(
                State(service.clone()),
                headers,
                serde_json::to_vec(&body).unwrap().into()
            )
            .await
            .unwrap_err()
            .0,
            StatusCode::BAD_REQUEST
        );
        drop(service);
        let service = Service::open_http(&path, std::num::NonZeroUsize::new(200).unwrap(), "anyseek-unit-test-secret")
            .await
            .unwrap();
        assert!(service.records.is_empty());
        assert_eq!(service.catalog.listing("tenant").await.unwrap().len(), 3);
        drop(service);
        std::fs::remove_dir_all(path).unwrap();
    }
}

fn openapi_document() -> Value {
    use utoipa::OpenApi;
    #[derive(utoipa::OpenApi)]
    #[openapi(components(schemas(
        CreateIndexRequest, SearchRequestObject, CollectionCreate, EventTimeRequest,
        EventTimeCheckpointRequest, TimeVectorRequest, TimeVectorRecall, TimeTextRequest,
        TimeAnnRequest, TimeEntityRequest, TimeEntityRecall, entity::EntityPathRequest,
        entity::EntityCheckpointRequest, anyseek::record::EntityCandidatePaths
    )))]
    struct Api;
    let mut doc = serde_json::to_value(Api::openapi()).unwrap();
    doc["openapi"] = json!("3.1.0");
    doc["info"] = json!({"title":"anyseek Record service","version":crate::VERSION,"description":"Bounded single-machine reliable Record/catalog and text/vector retrieval routes. Source and chunk identifiers are ordinary document metadata. Writes require stable operation and record identities. Batch writes are explicitly non-atomic; deletion plans require saved per-target operation IDs. Tenant namespaces are supplied by the trusted gateway; one configured service key protects requests. Credentials are never stored in the Catalog or included in backups. Collection restore and full-service recovery preserve namespace ownership and fence historical management operations. See docs/record-model.md for acceptance limits."});
    let schemas = doc["components"]["schemas"].as_object_mut().unwrap();
    schemas.insert("OperationId".into(),json!({"type":"object","required":["epoch","nonce"],"properties":{"epoch":{"type":"integer","minimum":0},"nonce":{"type":"string"}}}));
    schemas.insert("RecordWrite".into(),json!({"type":"object","additionalProperties":false,"required":["operation_id","record_id","expected","document"],"properties":{"operation_id":{"$ref":"#/components/schemas/OperationId"},"record_id":{"type":"string"},"expected":{"oneOf":[{"type":"string","enum":["Absent","Any"]},{"type":"object","required":["Match"],"properties":{"Match":{"type":"integer","minimum":0}},"additionalProperties":false}]},"document":{"type":["object","null"]}}}));
    schemas.get_mut("RecordWrite").unwrap()["required"] = json!(["operation_id","record_id","expected"]);
    schemas.get_mut("RecordWrite").unwrap()["anyOf"] = json!([{"required":["document"]},{"required":["vector_patch"]}]);
    schemas.get_mut("RecordWrite").unwrap()["properties"]["vector_patch"] = json!({"type":"object","minProperties":1,"description":"Fill absent vector fields with exact Match version; omit document. Preserves body version."});
    schemas.insert("TemporalMetadata".into(),json!({"type":"object","additionalProperties":false,"description":"UTC Unix milliseconds. TTL excludes expired bodies from retrieval; background maintenance reclaims them durably. Within a process evaluation time does not move backwards. After restart only the persisted time floor remains: an uncollected body may become visible again if wall-clock rollback crosses its deadline. TTL is not a privacy-erasure guarantee; business validity is independent.","properties":{"event_time_ms":{"type":["integer","null"],"minimum":-62135596800000i64,"maximum":253402300799999i64},"valid_from_ms":{"type":["integer","null"]},"valid_to_ms":{"type":["integer","null"]},"expire_at_ms":{"type":["integer","null"],"minimum":0,"maximum":253402300799999i64}}}));
    schemas.insert("TimeRange".into(),json!({"type":"object","additionalProperties":false,"description":"Half-open [from_ms,to_ms); missing endpoints are unbounded.","properties":{"from_ms":{"type":["integer","null"]},"to_ms":{"type":["integer","null"]}}}));
    schemas.insert("TemporalFilter".into(),json!({"type":"object","additionalProperties":false,"properties":{"event":{"anyOf":[{"$ref":"#/components/schemas/TimeRange"},{"type":"null"}]},"ingested":{"anyOf":[{"$ref":"#/components/schemas/TimeRange"},{"type":"null"}]},"valid_at_ms":{"type":["integer","null"]}}}));
    schemas.get_mut("RecordWrite").unwrap()["properties"]["temporal"]=json!({"anyOf":[{"$ref":"#/components/schemas/TemporalMetadata"},{"type":"null"}]});
    schemas.get_mut("SearchRequestObject").unwrap()["properties"]["temporal"]=json!({"anyOf":[{"$ref":"#/components/schemas/TemporalFilter"},{"type":"null"}]});
    schemas.get_mut("TimeVectorRequest").unwrap()["properties"]["temporal"]=json!({"anyOf":[{"$ref":"#/components/schemas/TemporalFilter"},{"type":"null"}]});
    schemas.get_mut("TimeVectorRequest").unwrap()["properties"]["all"] = json!({"const":true});
    schemas.get_mut("TimeVectorRequest").unwrap()["properties"]["count"] = json!({"const":false,"default":false});
    schemas.get_mut("TimeTextRequest").unwrap()["properties"]["temporal"]=json!({"anyOf":[{"$ref":"#/components/schemas/TemporalFilter"},{"type":"null"}]});
    schemas.get_mut("TimeTextRequest").unwrap()["properties"]["all"] = json!({"const":true});
    schemas.get_mut("TimeTextRequest").unwrap()["properties"]["count"] = json!({"const":false,"default":false});
    schemas.get_mut("TimeTextRequest").unwrap()["dependentRequired"] = json!({"query_vector":["all"],"all":["query_vector"]});
    schemas.get_mut("TimeAnnRequest").unwrap()["properties"]["temporal"] = json!({"anyOf":[{"$ref":"#/components/schemas/TemporalFilter"},{"type":"null"}]});
    schemas.get_mut("TimeAnnRequest").unwrap()["properties"]["count"] = json!({"const":false,"default":false});
    schemas.get_mut("TimeAnnRequest").unwrap()["properties"]["nprobe"]["maximum"] = json!(MAX_MIXED_NPROBE);
    schemas.get_mut("TimeAnnRequest").unwrap()["additionalProperties"] = json!(false);
    schemas.get_mut("TimeVectorRecall").unwrap()["properties"]["time"] = json!({
        "type":"object","additionalProperties":false,"required":["from_ms","to_ms"],
        "properties":{"from_ms":{"type":"integer"},"to_ms":{"type":"integer"}}
    });
    let time = schemas["TimeVectorRecall"]["properties"]["time"].clone();
    schemas.get_mut("TimeEntityRecall").unwrap()["properties"]["time"] = time;
    schemas.get_mut("TimeEntityRequest").unwrap()["properties"]["temporal"] = json!({"anyOf":[{"$ref":"#/components/schemas/TemporalFilter"},{"type":"null"}]});
    schemas.get_mut("TimeEntityRequest").unwrap()["properties"]["all"] = json!({"const":true});
    schemas.get_mut("TimeEntityRequest").unwrap()["properties"]["count"] = json!({"const":false,"default":false});
    schemas.get_mut("EventTimeRequest").unwrap()["properties"]["temporal"] = json!({
        "type":"object","additionalProperties":false,"required":["event"],"properties":{
            "event":{"type":"object","additionalProperties":false,"required":["from_ms","to_ms"],
                "description":"Nonempty half-open UTC milliseconds range",
                "properties":{"from_ms":{"type":"integer","minimum":-62135596800000i64},
                              "to_ms":{"type":"integer","maximum":253402300800000i64}}},
            "ingested":{"anyOf":[{"$ref":"#/components/schemas/TimeRange"},{"type":"null"}]},
            "valid_at_ms":{"type":["integer","null"]}
        }});
    schemas.insert("EventTimeResult".into(), json!({
        "type":"object","required":["visible_seq","evaluation_time_ms","hits"],"properties":{
            "visible_seq":{"type":"integer","minimum":0},"evaluation_time_ms":{"type":"integer","minimum":0},
            "hits":{"type":"array","maxItems":128,"description":"Descending event time, then ascending record ID. Documents contain only requested stored fields.",
                "items":{"type":"object","required":["record_id","version","document","temporal","ingested_at_ms"],
                    "properties":{"record_id":{"type":"string"},"version":{"type":"integer","minimum":1},
                        "document":{"type":"object"},"temporal":{"$ref":"#/components/schemas/TemporalMetadata"},
                        "ingested_at_ms":{"type":"integer","minimum":0},"expired_at_ms":{"type":["integer","null"]}}}}
        }}));
    let record = schemas["EventTimeResult"]["properties"]["hits"]["items"].clone();
    schemas.insert("TimeVectorResult".into(), json!({
        "type":"object","required":["visible_seq","evaluation_time_ms","count_total","hits"],"properties":{
            "visible_seq":{"type":"integer","minimum":0},"evaluation_time_ms":{"type":"integer","minimum":0},
            "count_total":{"type":"null"},"hits":{"type":"array","maxItems":64,"items":{
                "type":"object","required":["record","score","channels"],"properties":{
                    "record":record,"score":{"type":"number"},"channels":{"type":"array","minItems":1,"maxItems":4,
                        "items":{"type":"object","required":["channel","rank","rank_basis","raw_score","rrf_contribution"],"properties":{
                            "channel":{"enum":["time","lexical","vector","relation"]},"rank":{"type":"integer","minimum":0},"rank_basis":{"enum":["window_time","score","stable_adjacency"]},
                            "raw_score":{"type":["number","null"]},"rrf_contribution":{"type":"number"}}}}}}}}}));
    schemas.insert("GroupRecord".into(),json!({"type":"object","additionalProperties":false,"required":["record_id","document"],"properties":{
        "record_id":{"type":"string"},"document":{"type":"object"},"temporal":{"anyOf":[{"$ref":"#/components/schemas/TemporalMetadata"},{"type":"null"}]}}}));
    schemas.insert("GroupReplace".into(),json!({"type":"object","additionalProperties":false,"required":["operation_id","group_id","expected_group_version","records"],"properties":{
        "operation_id":{"$ref":"#/components/schemas/OperationId"},"group_id":{"type":"string","description":"Opaque business group ID within this collection."},
        "expected_group_version":{"type":"integer","minimum":0,"description":"Use 0 only when the group has never existed. Empty groups keep their version."},
        "records":{"type":"array","items":{"$ref":"#/components/schemas/GroupRecord"},"description":"Complete replacement membership; empty clears the group. Bounds apply to the expanded old plus new work."}}}));
    schemas.insert("GroupWithdrawal".into(),json!({"type":"object","additionalProperties":false,
        "required":["operation_id","group_id","expected_group_version","record_ids"],
        "properties":{
            "operation_id":{"$ref":"#/components/schemas/OperationId"},
            "group_id":{"type":"string","minLength":1,"maxLength":256},
            "expected_group_version":{"type":"integer","minimum":1},
            "record_ids":{"type":"array","minItems":1,"maxItems":64,"uniqueItems":true,"items":{"type":"string","minLength":1}}
        }}));
    schemas.insert("GroupReceipt".into(),json!({"type":"object","required":["seq","group_id","group_version","record_count"],"properties":{
        "seq":{"type":"integer","minimum":0},"group_id":{"type":"string"},"group_version":{"type":"integer","minimum":1},"record_count":{"type":"integer","minimum":0}}}));
    let mut paths = serde_json::Map::new();
    for (path, method, summary, schema) in [
        ("/api/v1/live", "get", "Server version", None),
        ("/api/v1/index/{id}/doc/{record_id}/status", "get", "Current technical version, visibility and pending vector fields", None),
        ("/api/v1/index", "get", "List collections in the supplied tenant namespace", None),
        (
            "/api/v1/index",
            "post",
            "Create an independent collection idempotently",
            Some(json!({"$ref":"#/components/schemas/CollectionCreate"})),
        ),
        (
            "/api/v1/index/{id}",
            "get",
            "Collection metadata and active statistics",
            None,
        ),
        (
            "/api/v1/index/{id}",
            "patch",
            "Bounded background checkpoint with concurrent committed tail",
            None,
        ),

        (
            "/api/v1/index/{id}/doc/{record_id}",
            "get",
            "Read original record envelope",
            None,
        ),
        (
            "/api/v1/index/{id}/query",
            "post",
            "Retrieve records and statistics from one view",
            Some(json!({"oneOf":[{"$ref":"#/components/schemas/SearchRequestObject"},{"$ref":"#/components/schemas/TimeVectorRequest"},{"$ref":"#/components/schemas/TimeTextRequest"},{"$ref":"#/components/schemas/TimeAnnRequest"},{"$ref":"#/components/schemas/TimeEntityRequest"}]})),
        ),
        (EVENT_TIME_QUERY_PATH, "post", "Query an opted-in pure event-time window",
            Some(json!({"$ref":"#/components/schemas/EventTimeRequest"}))),
        (EVENT_TIME_CHECKPOINT_PATH, "post", "Service administration: build a bounded local event-time checkpoint. Omit the tenant header and name the tenant in the body.",
            Some(json!({"$ref":"#/components/schemas/EventTimeCheckpointRequest"}))),
        (entity::QUERY_PATH, "post", "Query an opted-in directed entity hop in the authenticated tenant collection",
            Some(json!({"$ref":"#/components/schemas/EntityPathRequest"}))),
        (entity::CHECKPOINT_PATH, "post", "Service administration: build a bounded local entity checkpoint. Omit the tenant header and name the tenant in the body.",
            Some(json!({"$ref":"#/components/schemas/EntityCheckpointRequest"}))),
        ("/api/v1/index/{id}/ingest", "get", "Record committed_seq and asynchronous lexical_seq/vector_seq", None),
        ("/api/v1/index/{id}/group/replace","post","Replace a complete Record group atomically; retry the same operation identity and payload",Some(json!({"$ref":"#/components/schemas/GroupReplace"}))),
        (GROUP_WITHDRAW_PATH,"post","Atomically withdraw group members in local storage without archival",Some(json!({"$ref":"#/components/schemas/GroupWithdrawal"}))),
        (GROUP_READ_PATH, "post", "Read complete groups at one Record cut within a collection", Some(json!({
            "type":"object", "additionalProperties":false, "required":["group_ids"], "properties":{
                "group_ids":{"type":"array","minItems":1,"maxItems":16,"uniqueItems":true,"items":{"type":"string","minLength":1,"maxLength":256}},
                "fields":{"type":"array","maxItems":128,"items":{"type":"string","maxLength":256}}
            }
        }))),
        ("/api/v1/index/{id}/group","get","Current group version, including an empty group's tombstone; not an operation outcome lookup",None),
        (
            "/api/v1/index/{id}/operation/{epoch}/{nonce}",
            "get",
            "Authorized data operation status",
            None,
        ),
        (
            "/api/v1/catalog/operation/{epoch}/{nonce}",
            "get",
            "Master: control-plane operation status",
            None,
        ),
        (
            "/api/v1/index/{id}/iterator",
            "post",
            "Stable identity page; cursor conflicts if view changed",
            Some(
                json!({"type":"object","properties":{"cursor":{"type":"object"},"length":{"type":"integer","minimum":1},"fields":{"type":"array","items":{"type":"string"}}}}),
            ),
        ),
        (
            "/api/v1/index/{id}/batch",
            "post",
            "Submit 1..100 independent creates, conditional replacements, deletions, or vector patches. Inspect each item for its receipt or error.",
            Some(
                json!({"type":"object","additionalProperties":false,"required":["writes"],"properties":{"writes":{"type":"array","minItems":1,"maxItems":100,"items":{"$ref":"#/components/schemas/RecordWrite"}}}}),
            ),
        ),
        (
            "/api/v1/index/{id}/delete-plan",
            "post",
            "Read-only all/ids/query deletion target selection; save plan and assign original operation IDs before batch execution",
            Some(
                json!({"type":"object","required":["select"],"properties":{"select":{"enum":["all","ids","query"]},"record_ids":{"type":"array","items":{"type":"string"}},"query":{"$ref":"#/components/schemas/SearchRequestObject"}}}),
            ),
        ),
        (
            "/api/v1/index/{id}/backup",
            "post",
            "Independent local collection checkpoint; retry same operation for same snapshot",
            Some(
                json!({"type":"object","required":["operation_id"],"properties":{"operation_id":{"$ref":"#/components/schemas/OperationId"}}}),
            ),
        ),
        (
            "/api/v1/backups",
            "get",
            "Master: list local backup identities and durable retirement state",
            None,
        ),
        (
            "/api/v1/backups/{id}",
            "delete",
            "Master: durably retire backup and reclaim files; unfinished restore pins reject retirement",
            Some(
                json!({"type":"object","required":["operation_id"],"properties":{"operation_id":{"$ref":"#/components/schemas/OperationId"}}}),
            ),
        ),
        (
            "/api/v1/restore",
            "post",
            "Restore own Tenant backup into a new collection",
            Some(
                json!({"type":"object","required":["operation_id","backup_id","collection_id"],"properties":{"operation_id":{"$ref":"#/components/schemas/OperationId"},"backup_id":{"type":"string"},"collection_id":{"type":"string"}}}),
            ),
        ),
        (
            "/api/v1/index/{id}",
            "delete",
            "Delete collection of the authenticated Tenant; physical reclamation deferred",
            Some(
                json!({"type":"object","required":["operation_id"],"properties":{"operation_id":{"$ref":"#/components/schemas/OperationId"}}}),
            ),
        ),
        (
            "/api/v1/service-backups",
            "post",
            "Master: complete consistent local service snapshot",
            Some(
                json!({"type":"object","required":["operation_id"],"properties":{"operation_id":{"$ref":"#/components/schemas/OperationId"}}}),
            ),
        ),
        (
            "/api/v1/service-restores",
            "post",
            "Master: restore into new stopped root; historical authorization never revived",
            Some(
                json!({"type":"object","required":["operation_id","backup_id"],"properties":{"operation_id":{"$ref":"#/components/schemas/OperationId"},"backup_id":{"type":"string"}}}),
            ),
        ),
    ] {
        let mut operation = json!({"summary":summary,"responses":{"200":{"description":"Success; JSON response"},"default":{"description":"JSON code/message error; 409 conflict, 410 expired, 429 busy (admission before operation lookup; earlier attempts remain unresolved), 503 durable_pending/outcome_unknown/recovery_required"}}});
        if path.ends_with("/batch") && method == "post" {
            let item = json!({"type":"object","required":["operation_id","code"],
                "oneOf":[{"properties":{"code":{"const":"applied"}},"required":["receipt","expires_at"]},
                    {"properties":{"code":{"not":{"const":"applied"}}},"not":{"required":["receipt"]}}],
                "properties":{
                    "operation_id":{"$ref":"#/components/schemas/OperationId"},
                    "code":{"type":"string","description":"applied, a typed error such as conflict/busy/outcome_unknown/durable_pending, or not_attempted"},
                    "receipt":{"type":"object","required":["seq","version","record_id"],"properties":{
                        "seq":{"type":"integer","minimum":1},"version":{"type":"integer","minimum":1},"record_id":{"type":"string"}}},
                    "expires_at":{"type":"integer","minimum":0},
                    "message":{"type":"string"},"status":{"type":"integer"}
                }});
            operation["responses"]["200"] = json!({"description":"Ordered item decisions including failures and unattempted items. An applied receipt confirms a durable, queryable write.",
                "content":{"application/json":{"schema":{"type":"object","required":["atomic","results"],"properties":{
                    "atomic":{"const":false},"results":{"type":"array","items":item}
                }}}}});
        }
        if path.ends_with("/ingest") && method == "get" {
            operation["responses"]["200"]=json!({"description":"All sequence fields use Record sequence space; null committed_seq requires recovery",
                "content":{"application/json":{"schema":{"type":"object","required":["committed_seq","lexical_seq","vector_seq","index_error","recovery_required"],"properties":{
                    "committed_seq":{"type":["integer","null"],"minimum":0},"lexical_seq":{"type":"integer","minimum":0},"vector_seq":{"type":"integer","minimum":0},
                    "index_error":{"type":["string","null"]},"recovery_required":{"type":"boolean"}}}}}});
        }
        if path.ends_with("/event-time/query") {
            operation["responses"]["200"] = json!({"description":"Exact bounded latest-first window at one cut",
                "content":{"application/json":{"schema":{"$ref":"#/components/schemas/EventTimeResult"}}}});
            operation["responses"]["400"] = json!({"description":"Invalid request (rejected), projection unavailable (event_time_unavailable), or work budget exceeded (event_time_budget)"});
            operation["responses"]["429"] = json!({"description":"Temporary admission, publication, or deadline refusal (busy)"});
            operation["responses"]["503"] = json!({"description":"Storage integrity or recovery failure (storage_error or recovery_required)"});
        }
        if path == "/api/v1/index/{id}/query" {
            operation["description"] = json!("The explicit recall.time mode requires all=true and returns two-channel RRF at one local cut. The default query contract is unchanged.");
            operation["responses"]["200"]["description"] = json!("Ordinary query response or bounded time/vector result");
        }
        if path == entity::QUERY_PATH {
            operation["responses"]["200"] = json!({"description":"Canonical record identities and versions at one authorized cut",
                "content":{"application/json":{"schema":{"$ref":"#/components/schemas/EntityCandidatePaths"}}}});
            operation["responses"]["400"] = json!({"description":"Invalid keys, unavailable sidecar, or exhausted visit or work budget (rejected); no partial paths"});
            operation["responses"]["403"] = json!({"description":"The original collection generation is unavailable to this tenant (unauthorized)"});
            operation["responses"]["429"] = json!({"description":"Temporary admission, publication, expiry, or deadline refusal (busy)"});
        }
        if matches!(path, EVENT_TIME_CHECKPOINT_PATH | entity::CHECKPOINT_PATH) {
            if path == EVENT_TIME_CHECKPOINT_PATH {
                operation["description"] = json!("No operation ID. After a timeout, query the current projection before explicitly starting a new build. A successful query can use a previous projection and does not confirm the refresh.");
            }
            operation["responses"]["default"] = json!({"description":"JSON code/message error"});
            operation["responses"]["200"] = json!({"description":"Published checkpoint cut",
                "content":{"application/json":{"schema":{"type":"object","required":["indexed_seq"],
                    "properties":{"indexed_seq":{"type":"integer","minimum":0}}}}}});
            operation["responses"]["403"] = json!({"description":"Tenant-scoped credentials cannot request administrative construction"});
            operation["responses"]["429"] = json!({"description":"Busy. A timeout before checkpoint admission does not start a build."});
            operation["responses"]["503"] = json!({"description":"Build failure or outcome_unknown. After admission the wait can end while the build continues."});
        }
        let mut params = vec![
            json!({"name":"apikey","in":"header","required":path!="/api/v1/live","schema":{"type":"string"}}),
        ];
        if !matches!(path, "/api/v1/live" | "/api/v1/backups" | "/api/v1/backups/{id}"
            | "/api/v1/service-backups" | "/api/v1/service-restores" | EVENT_TIME_CHECKPOINT_PATH | entity::CHECKPOINT_PATH
            | "/api/v1/catalog/operation/{epoch}/{nonce}") {
            params.push(json!({"name":"X-AnySeek-Tenant","in":"header","required":true,
                "description":"Tenant namespace supplied by the authenticated gateway; not a user credential.",
                "schema":{"type":"string","pattern":"^[a-z0-9][a-z0-9_-]{0,62}$"}}));
        }
        for part in path.split('/') {
            if let Some(name) = part.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                params.push(json!({"name":name,"in":"path","required":true,"schema":{"type":if name=="epoch"{"integer"}else{"string"}}}));
            }
        }
        if path == "/api/v1/index/{id}/group" {
            params.push(json!({"name":"group_id","in":"query","required":true,"schema":{"type":"string"}}));
            operation["responses"]["200"]=json!({"description":"Current group version","content":{"application/json":{"schema":{"type":"object","required":["group_id","group_version"],"properties":{"group_id":{"type":"string"},"group_version":{"type":"integer","minimum":1}}}}}});
        }
        if path.ends_with("/group/replace") || path == GROUP_WITHDRAW_PATH {
            operation["responses"]["200"]=json!({"description":"Durable and searchable atomic group receipt; replay returns the original receipt","content":{"application/json":{"schema":{"type":"object","required":["atomic","operation_id","receipt","expires_at"],"properties":{"atomic":{"const":true},"operation_id":{"$ref":"#/components/schemas/OperationId"},"receipt":{"$ref":"#/components/schemas/GroupReceipt"},"expires_at":{"type":"integer"}}}}}});
        }
        if path == GROUP_WITHDRAW_PATH {
            operation["responses"]["400"] = json!({"description":"Invalid request (rejected), or the collection backend does not accept native group withdrawal (group_withdrawal_unsupported)."});
        }
        if path == GROUP_READ_PATH {
            operation["responses"]["200"] = json!({"description":"One durable cut with ordered groups. A missing group has a null version. A cleared or expired group keeps its version.","content":{"application/json":{"schema":{
                "type":"object","required":["visible_seq","evaluation_time_ms","groups"],"properties":{
                    "visible_seq":{"type":"integer","minimum":0},"evaluation_time_ms":{"type":"integer","minimum":0},
                    "groups":{"type":"array","items":{"type":"object","required":["group_id","group_version","records"],"properties":{
                        "group_id":{"type":"string"},"group_version":{"type":["integer","null"],"minimum":1},"records":{"type":"array","items":{"type":"object"}}
                    }}}
                }
            }}}});
            operation["responses"]["400"] = json!({"description":"Invalid group selection or read budget exceeded"});
            operation["responses"]["429"] = json!({"description":"Temporary admission or expiry refusal (busy)"});
        }
        operation["parameters"] = json!(params);
        if let Some(schema) = schema {
            operation["requestBody"] =
                json!({"required":true,"content":{"application/json":{"schema":schema}}});
        }
        paths.entry(path).or_insert(json!({}))[method] = operation;
    }
    doc["paths"] = Value::Object(paths);
    diagnostics::describe_openapi(&mut doc);
    doc
}

/// Generate the reference for the mounted Tenant/Record router.
/// Emit the service OpenAPI document.
pub fn generate_openapi() {
    let text = serde_json::to_string_pretty(&openapi_document()).unwrap();
    println!("{text}");
    let parent = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    std::fs::write(parent.join("openapi.json"), &text).unwrap();
    // JSON is valid YAML 1.2; keep both existing output filenames consistent.
    std::fs::write(parent.join("openapi.yml"), text).unwrap();
}

#[cfg(test)]
#[test]
fn unread_admission_refusal_closes_only_http1_connections() {
    for version in [axum::http::Version::HTTP_10, axum::http::Version::HTTP_11, axum::http::Version::HTTP_2] {
        let response = admission_refusal(Error::from(CatalogError::Busy), version);
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers().get(axum::http::header::CONNECTION).map(|h| h.to_str().unwrap()),
            if version == axum::http::Version::HTTP_2 { None } else { Some("close") });
    }
}

#[cfg(test)]
#[test]
fn identity_schemas_and_external_sync_routes_are_strict() {
    let doc = openapi_document();
    assert!(doc["paths"].get("/api/v1/index/{id}/doc").is_none());
    assert!(doc["paths"].get("/api/v1/index/{id}/batch").is_some());
    for name in ["RecordWrite", "GroupRecord", "GroupReplace"] {
        let schema = &doc["components"]["schemas"][name];
        assert!(schema["properties"].get("routing_key").is_none());
        assert_eq!(schema["additionalProperties"], false);
    }
    let paths = doc["paths"].as_object().unwrap();
    assert!(paths.contains_key("/api/v1/index/{id}/operation/{epoch}/{nonce}"));
    assert!(paths.contains_key("/api/v1/index/{id}/group/replace"));
    assert!(paths.contains_key(GROUP_READ_PATH));
    assert!(paths.contains_key("/api/v1/index/{id}/group"));
    assert_eq!(doc["components"]["schemas"]["GroupReplace"]["properties"]["expected_group_version"]["minimum"],0);
    assert_eq!(doc["components"]["schemas"]["GroupRecord"]["required"],json!(["record_id","document"]));
    assert!(!paths.contains_key("/api/v1/index/{id}/ingest/operation/{epoch}/{nonce}"));
    assert!(paths.keys().all(|path| !path.contains("/bootstrap") && !path.ends_with("/changes")));
    for path in ["/api/v1/index/{id}/iterator", "/api/v1/index/{id}/doc/{record_id}"] {
        assert!(paths.contains_key(path));
    }
}

#[cfg(test)]
#[test]
fn batch_schema_has_item_receipts_and_ingest_is_progress_only() {
    let doc = openapi_document();
    let paths = &doc["paths"];
    let post = &paths["/api/v1/index/{id}/batch"]["post"];
    let item = &post["responses"]["200"]["content"]["application/json"]["schema"]["properties"]["results"]["items"];
    assert_eq!(item["oneOf"][0]["properties"]["code"]["const"], "applied");
    assert_eq!(item["oneOf"][0]["required"], json!(["receipt", "expires_at"]));
    let progress = &paths["/api/v1/index/{id}/ingest"];
    assert!(progress.get("get").is_some());
    assert!(progress.get("post").is_none());
}

#[cfg(test)]
#[test]
fn document_upload_protocol_is_absent_from_schema() {
    let doc = openapi_document();
    assert!(doc["paths"].get("/api/v1/index/{id}/doc/{record_id}/generation").is_none());
    let write = &doc["components"]["schemas"]["RecordWrite"];
    assert!(write["properties"].get("generation").is_none());
    assert_eq!(write["anyOf"], json!([{"required":["document"]},{"required":["vector_patch"]}]));
}
