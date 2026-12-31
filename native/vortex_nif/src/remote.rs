use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::{BoxFuture, Fuse, Shared, WeakShared};
use futures::{FutureExt, StreamExt};
use object_store::aws::{AmazonS3Builder, AwsCredential, S3ConditionalPut};
use object_store::client::{
    CredentialProvider, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
    HttpResponse, HttpService,
};
use object_store::path::Path;
use object_store::{
    ClientOptions, GetOptions, GetRange, GetResult, ObjectMeta, ObjectStore, ObjectStoreExt,
    RetryConfig,
};
use reqwest::header::{
    ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, ETAG, IF_MATCH, RANGE,
};
use reqwest::{Client, StatusCode, Url};
use rustler::{Atom, Encoder, Env, LocalPid, Resource, ResourceArc, Term};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex::error::{VortexError, VortexResult};
use vortex::file::{OpenOptionsSessionExt, SegmentSpec, VortexFile};
use vortex::io::VortexReadAt;
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};

use crate::shared_reads::{Failures, Origin, Readers, forget};
use crate::{atoms, local, request, stats};

mod multipart;
use multipart::S3;

const MAX_RANGE: usize = 64 * 1024 * 1024;
const MAX_ATTEMPTS: u32 = 3;
/// Concurrent range requests per client. Further reads wait for a slot.
const MAX_RANGE_REQUESTS: usize = 32;
/// The end of a file that is read to open it, as much as the reader of the footer asks for first.
const TAIL: u64 = 65_535;
/// Largest range built from several segments.
const MAX_MERGED: u64 = 1024 * 1024;
/// Most bytes that merging may add to one request without a reader waiting for them.
const MAX_SPECULATIVE: u64 = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    NotFound,
    Permission,
    Exists,
    Changed,
    InvalidResponse,
    Limit,
    Temporary,
    CommitUnknown,
}

impl Failure {
    pub fn code(self) -> Atom {
        match self {
            Self::NotFound => atoms::not_found(),
            Self::Permission => atoms::permission_denied(),
            Self::Exists => atoms::already_exists(),
            Self::Changed => atoms::source_changed(),
            Self::InvalidResponse | Self::Temporary => atoms::io(),
            Self::Limit => atoms::resource_limit(),
            Self::CommitUnknown => atoms::commit_unknown(),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl std::error::Error for Failure {}

type RangeResult = Result<ByteBuffer, Failure>;
type RangeFuture = Fuse<BoxFuture<'static, RangeResult>>;
type SharedRange = Shared<RangeFuture>;

#[derive(Clone, PartialEq, Eq, Hash)]
struct RangeKey {
    object: Arc<str>,
    identity: Identity,
    start: u64,
    end: u64,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Identity {
    size: u64,
    etag: Option<String>,
    version: Option<String>,
}

impl RangeKey {
    fn covers(&self, other: &Self) -> bool {
        self.start <= other.start
            && self.end >= other.end
            && (Arc::ptr_eq(&self.object, &other.object) || self.object == other.object)
            && self.identity == other.identity
    }

    /// The bytes of `part` within the bytes of this range.
    fn part(&self, data: &ByteBuffer, part: &Self) -> ByteBuffer {
        let start = (part.start - self.start) as usize;
        data.slice_unaligned(start..start + (part.end - part.start) as usize)
    }
}

#[derive(Default)]
struct Cache {
    entries: VecDeque<(RangeKey, ByteBuffer)>,
    flights: HashMap<RangeKey, WeakShared<RangeFuture>>,
    bytes: u64,
}

impl Cache {
    fn insert(&mut self, key: RangeKey, data: ByteBuffer, limit: u64) {
        let size = data.len() as u64;
        if size > limit {
            return;
        }
        while self.bytes.saturating_add(size) > limit || self.entries.len() >= 256 {
            if let Some((_, entry)) = self.entries.pop_front() {
                self.bytes -= entry.len() as u64;
            } else {
                break;
            }
        }
        self.bytes += size;
        self.entries.push_back((key, data));
    }

    /// Drops the ranges of an object, whatever its identity.
    fn forget(&mut self, object: &str) {
        self.entries
            .retain(|(key, _)| key.object.as_ref() != object);
        self.bytes = self
            .entries
            .iter()
            .map(|(_, entry)| entry.len() as u64)
            .sum();
    }
}

enum Store {
    Http { client: Client, base: Url },
    S3(Arc<S3>),
}

struct Remote {
    store: Store,
    timeout: Duration,
    cache_bytes: u64,
    cache: Mutex<Cache>,
    requests: Arc<AtomicU64>,
    bytes: AtomicU64,
    cache_hits: AtomicU64,
    range_slots: Semaphore,
    /// The server gives no ranges that count from the end of an object.
    no_suffix: AtomicBool,
}

/// Lets go of what open files hold of an object once a request that changes it has ended, even if
/// nobody waited for its answer.
struct Changing(Origin);

impl Drop for Changing {
    fn drop(&mut self) {
        forget(&self.0);
    }
}

struct Storage(
    Mutex<Option<Arc<Remote>>>,
    #[allow(dead_code)] stats::Tracked,
);

#[rustler::resource_impl]
impl Resource for Storage {}

impl Storage {
    fn get(&self) -> Result<Arc<Remote>, Atom> {
        self.0
            .lock()
            .map_err(|_| atoms::internal())?
            .clone()
            .ok_or_else(atoms::closed)
    }
}

#[derive(Clone, Debug)]
struct Connector(Arc<StoreClient>);

impl HttpConnector for Connector {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(StoreService(self.0.clone())))
    }
}

/// Sends the requests of an S3 client, none of which follows a redirect.
#[derive(Debug)]
struct StoreClient {
    client: Client,
    /// Has no time limit of its own, see `upload`.
    uploads: Client,
    timeout: Duration,
    uploading: AtomicUsize,
}

#[derive(Debug)]
struct StoreService(Arc<StoreClient>);

#[async_trait::async_trait]
impl HttpService for StoreService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if request.method() == reqwest::Method::PUT {
            self.0.upload(request).await
        } else {
            HttpService::call(&self.0.client, request).await
        }
    }
}

impl StoreClient {
    /// Uploads that run at the same time share the connection, so each takes longer than alone.
    /// The time that passes counts for each of them only by its share.
    async fn upload(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        struct Uploading<'a>(&'a AtomicUsize);
        impl Drop for Uploading<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        self.uploading.fetch_add(1, Ordering::Relaxed);
        let _uploading = Uploading(&self.uploading);
        let expired = async {
            let mut left = self.timeout;
            while !left.is_zero() {
                let step = left.min(Duration::from_millis(50));
                let started = tokio::time::Instant::now();
                tokio::time::sleep(step).await;
                let running = self.uploading.load(Ordering::Relaxed).max(1);
                left = left.saturating_sub(started.elapsed() / running as u32);
            }
        };
        let answered = async {
            let response = HttpService::call(&self.uploads, request).await?;
            if response.status().is_success() {
                return Ok(response);
            }
            // The store reads the body of an error, which has to arrive in time as well.
            let (parts, body) = response.into_parts();
            Ok(HttpResponse::from_parts(parts, body.bytes().await?.into()))
        };
        tokio::select! {
            response = answered => response,
            _ = expired => Err(HttpError::new(HttpErrorKind::Timeout, Failure::Temporary)),
        }
    }
}

type S3Options = (String, String, String, String, Option<String>);

#[rustler::nif(schedule = "DirtyIo")]
fn storage_new(
    env: Env<'_>,
    endpoint: String,
    allow_http: bool,
    timeout_ms: u64,
    cache_bytes: u64,
    s3: Option<S3Options>,
    headers: Vec<(String, String)>,
) -> Term<'_> {
    new_storage(endpoint, allow_http, timeout_ms, cache_bytes, s3, headers).encode(env)
}

fn new_storage(
    endpoint: String,
    allow_http: bool,
    timeout_ms: u64,
    cache_bytes: u64,
    s3: Option<S3Options>,
    headers: Vec<(String, String)>,
) -> Result<ResourceArc<Storage>, Atom> {
    let base = Url::parse(&endpoint).map_err(|_| atoms::io())?;
    if !matches!(base.scheme(), "https" | "http")
        || base.host().is_none()
        || (base.scheme() == "http" && !allow_http)
        || !base.username().is_empty()
        || base.password().is_some()
        || base.query().is_some()
        || base.fragment().is_some()
    {
        return Err(atoms::io());
    }
    let duration = Duration::from_millis(timeout_ms);
    let mut defaults = reqwest::header::HeaderMap::new();
    for (name, value) in headers {
        let name = reqwest::header::HeaderName::try_from(name).map_err(|_| atoms::io())?;
        let mut value = reqwest::header::HeaderValue::try_from(value).map_err(|_| atoms::io())?;
        value.set_sensitive(true);
        defaults.append(name, value);
    }
    let builder = || {
        Client::builder()
            .default_headers(defaults.clone())
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(duration.min(Duration::from_secs(5)))
            .https_only(!allow_http)
    };
    let client = builder()
        .timeout(duration)
        .build()
        .map_err(|_| atoms::io())?;

    let requests = Arc::new(AtomicU64::new(0));
    let store = if let Some((bucket, region, access, secret, token)) = s3 {
        let connector = Connector(Arc::new(StoreClient {
            client: client.clone(),
            uploads: builder().build().map_err(|_| atoms::io())?,
            timeout: duration,
            uploading: AtomicUsize::new(0),
        }));
        let credentials = Arc::new(Credentials::new(access, secret, token)?);
        let builder = AmazonS3Builder::new()
            .with_bucket_name(&bucket)
            .with_region(&region)
            .with_credentials(credentials.clone())
            .with_endpoint(base.as_str())
            .with_allow_http(allow_http)
            .with_virtual_hosted_style_request(false)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            // One DELETE request for one key, not a POST that takes a list of keys.
            .with_disable_bulk_delete(true)
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_http_connector(connector);
        let store = builder.build().map_err(|_| atoms::io())?;
        Store::S3(Arc::new(S3::new(
            store,
            client,
            base,
            bucket,
            region,
            credentials,
            requests.clone(),
        )))
    } else {
        Store::Http { client, base }
    };

    let remote = Remote {
        store,
        timeout: duration,
        cache_bytes,
        cache: Mutex::new(Cache::default()),
        requests,
        bytes: AtomicU64::new(0),
        cache_hits: AtomicU64::new(0),
        range_slots: Semaphore::new(MAX_RANGE_REQUESTS),
        no_suffix: AtomicBool::new(false),
    };
    Ok(ResourceArc::new(Storage(
        Mutex::new(Some(Arc::new(remote))),
        stats::Tracked::new(stats::Kind::Storage),
    )))
}

/// S3 credentials that every request reads when it is signed.
pub struct Credentials(Mutex<Arc<AwsCredential>>);

impl std::fmt::Debug for Credentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Credentials")
    }
}

impl Credentials {
    fn new(key_id: String, secret_key: String, token: Option<String>) -> Result<Self, Atom> {
        aws_credential(key_id, secret_key, token).map(|credential| Self(Mutex::new(credential)))
    }

    fn replace(&self, credential: Arc<AwsCredential>) -> Result<(), Atom> {
        *self.0.lock().map_err(|_| atoms::internal())? = credential;
        Ok(())
    }
}

fn aws_credential(
    key_id: String,
    secret_key: String,
    token: Option<String>,
) -> Result<Arc<AwsCredential>, Atom> {
    // Both are sent as header text.
    for text in [Some(&key_id), token.as_ref()].into_iter().flatten() {
        if reqwest::header::HeaderValue::from_str(text).is_err() {
            return Err(atoms::io());
        }
    }
    Ok(Arc::new(AwsCredential {
        key_id,
        secret_key,
        token,
    }))
}

#[async_trait::async_trait]
impl CredentialProvider for Credentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        self.0
            .lock()
            .map(|credential| credential.clone())
            .map_err(|_| object_store::Error::Generic {
                store: "S3",
                source: "credentials are unavailable".into(),
            })
    }
}

#[rustler::nif]
fn storage_credentials(
    storage: ResourceArc<Storage>,
    credentials: (String, String, Option<String>),
) -> Result<Atom, Atom> {
    let remote = storage.get()?;
    let Store::S3(client) = &remote.store else {
        return Err(atoms::unsupported_operation());
    };
    let (key_id, secret_key, token) = credentials;
    client
        .credentials
        .replace(aws_credential(key_id, secret_key, token)?)?;
    Ok(atoms::ok())
}

#[rustler::nif]
fn storage_stats(storage: ResourceArc<Storage>) -> Result<(u64, u64, u64, u64, u64), Atom> {
    let remote = storage.get()?;
    let (pending, cleanup_failures) = match &remote.store {
        Store::S3(client) => (
            client.pending_uploads.load(Ordering::Relaxed),
            client.cleanup_failures.load(Ordering::Relaxed),
        ),
        Store::Http { .. } => (0, 0),
    };
    Ok((
        remote.requests.load(Ordering::Relaxed),
        remote.bytes.load(Ordering::Relaxed),
        remote.cache_hits.load(Ordering::Relaxed),
        pending,
        cleanup_failures,
    ))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn storage_close(storage: ResourceArc<Storage>) -> Result<Atom, Atom> {
    let remote = storage.0.lock().map_err(|_| atoms::internal())?.take();
    drop(remote);
    Ok(atoms::ok())
}

#[rustler::nif]
fn file_open_object(
    env: Env,
    storage: ResourceArc<Storage>,
    key: String,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let client = storage.get()?;
    check_key(&key)?;
    request::submit(env, owner, timeout, async move {
        let (identity, tail) = client.open(&key).await.map_err(Failure::code)?;
        let size = identity.size;
        let reader = Arc::new(RemoteReader {
            client,
            object: key.into(),
            identity,
        });
        let session = &request::executor()?.session;
        let opened = session
            .open_options()
            .without_segment_cache()
            .with_file_size(size)
            .with_initial_read_size(0)
            .open_read(TailReader {
                reader: reader.as_ref().clone(),
                tail,
            })
            .await
            .map_err(local::read_error)?;
        let footer = opened.footer().clone();
        let failures = Failures::default();
        let source = Arc::new(RemoteSegmentSource {
            failures: failures.clone(),
            reader: reader.clone(),
            segments: footer.segment_map().clone(),
            pending: Arc::default(),
        });
        drop(opened);
        let file = VortexFile::new(footer, source, session.clone());
        // Without a cache, every query asks the server, which tells it if the object has changed.
        let keep = reader.client.cache_bytes > 0;
        let origin = reader.client.origin(&reader.object);
        let readers = if keep {
            Readers::kept(file, Some(origin))
        } else {
            Readers::alone(Arc::new(file))
        };
        failures.watch(&readers);
        Ok(local::EncodedFile(local::File::new(
            readers, keep, reader, None,
        )))
    })
}

fn check_key(key: &str) -> Result<(), Atom> {
    if key.is_empty()
        || key.len() > 4096
        || key.chars().any(char::is_control)
        || key.split('/').any(|part| matches!(part, "" | "." | ".."))
    {
        return Err(atoms::invalid_key());
    }
    Ok(())
}

#[derive(Clone)]
struct RemoteReader {
    client: Arc<Remote>,
    object: Arc<str>,
    identity: Identity,
}

/// Reads segments, merging reads of nearby segments into one range request.
///
/// A scan registers every segment that it may need before it polls the first one. A polled read
/// takes along the neighbors that other readers are waiting for, and a small amount of data
/// that nobody waits for yet, because one more round trip costs more than those bytes. Each
/// read holds the shared request only while it is alive, so the request is cancelled when its
/// last reader goes away.
///
/// The queries on a file share the readers of its dictionaries and zone maps, which stay when the
/// query that started them is cancelled, and nobody may ask them again for long. A request
/// therefore runs by itself, or it would keep its place among the requests of the client.
struct RemoteSegmentSource {
    failures: Failures,
    reader: Arc<RemoteReader>,
    segments: Arc<[SegmentSpec]>,
    pending: Arc<PendingReads>,
}

#[derive(Default)]
struct PendingReads(Mutex<PendingState>);

#[derive(Default)]
struct PendingState {
    next_id: u64,
    /// Live reads by offset, then registration order.
    reads: BTreeMap<(u64, u64), PendingRead>,
}

struct PendingRead {
    end: u64,
    polled: bool,
    flight: Option<Flight>,
}

/// A range request shared by the reads merged into it.
#[derive(Clone)]
struct Flight {
    key: RangeKey,
    data: SharedRange,
    #[allow(dead_code)]
    task: Arc<FlightTask>,
}

/// Runs a request for as long as anything refers to it.
struct FlightTask(JoinHandle<()>);

impl Flight {
    fn start(key: RangeKey, data: impl Future<Output = RangeResult> + Send + 'static) -> Self {
        let data = data.boxed().fuse().shared();
        let task = tokio::spawn(data.clone().map(drop));
        let task = Arc::new(FlightTask(task));
        Self { key, data, task }
    }
}

impl Drop for FlightTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Keeps a read registered for as long as its future exists.
struct Registration {
    pending: Arc<PendingReads>,
    id: (u64, u64),
}

impl Drop for Registration {
    fn drop(&mut self) {
        let removed = self.pending.lock().reads.remove(&self.id);
        // The last reader cancels its request here, outside of the lock.
        drop(removed);
    }
}

impl PendingReads {
    fn lock(&self) -> MutexGuard<'_, PendingState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn register(self: &Arc<Self>, start: u64, end: u64) -> Registration {
        let mut state = self.lock();
        let id = (start, state.next_id);
        state.next_id += 1;
        state.reads.insert(
            id,
            PendingRead {
                end,
                polled: false,
                flight: None,
            },
        );
        Registration {
            pending: self.clone(),
            id,
        }
    }

    /// Returns the request that serves a read, creating it with `fetch` for the read and its
    /// neighbors if no earlier request took this read along.
    fn flight(
        &self,
        id: (u64, u64),
        max_bytes: u64,
        fetch: impl FnOnce(Range<u64>) -> Flight,
    ) -> Option<Flight> {
        let mut state = self.lock();
        let read = state.reads.get(&id)?;
        if let Some(flight) = &read.flight {
            return Some(flight.clone());
        }
        let (range, members) = state.merge(id, read.end, max_bytes);
        let flight = fetch(range);
        for member in members {
            if let Some(read) = state.reads.get_mut(&member) {
                read.flight = Some(flight.clone());
            }
        }
        Some(flight)
    }
}

impl PendingState {
    fn merge(&self, id: (u64, u64), end: u64, max_bytes: u64) -> (Range<u64>, Vec<(u64, u64)>) {
        let mut range = id.0..end;
        let mut members = vec![id];
        let mut speculative = 0;
        let mut accept = |range: &mut Range<u64>, start: u64, read: &PendingRead| {
            let merged = range.start.min(start)..range.end.max(read.end);
            let added = (merged.end - merged.start) - (range.end - range.start);
            let wanted = if read.polled { read.end - start } else { 0 };
            let unasked = speculative + added.saturating_sub(wanted);
            if unasked > MAX_SPECULATIVE || (added > 0 && merged.end - merged.start > max_bytes) {
                return false;
            }
            speculative = unasked;
            *range = merged;
            true
        };
        for (&other, read) in self.reads.range((id.0, 0)..) {
            if other == id || read.flight.is_some() {
                continue;
            }
            if !accept(&mut range, other.0, read) {
                break;
            }
            members.push(other);
        }
        for (&other, read) in self.reads.range(..(id.0, 0)).rev() {
            if read.flight.is_some() {
                continue;
            }
            if !accept(&mut range, other.0, read) {
                break;
            }
            members.push(other);
        }
        (range, members)
    }
}

impl SegmentSource for RemoteSegmentSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let failed = |failure| async move { Err(VortexError::external(failure)) }.boxed();
        let Some(spec) = self.segments.get(*id as usize) else {
            return failed(Failure::InvalidResponse);
        };
        if spec.length == 0 {
            return self.reader.read_at(spec.offset, 0, spec.alignment);
        }
        let Some(key) = self.reader.key(spec.offset, spec.length as usize) else {
            return failed(Failure::Limit);
        };
        let alignment = spec.alignment;
        let reader = self.reader.clone();
        let failures = self.failures.clone();
        let read = self.pending.register(key.start, key.end);
        async move {
            let client = &reader.client;
            let data = if let Some(data) = client.cached(&key) {
                data
            } else {
                if let Some(read) = read.pending.lock().reads.get_mut(&read.id) {
                    read.polled = true;
                }
                // Let the other columns and splits of this scan poll their reads first.
                tokio::task::yield_now().await;
                // A merged range must fit in the cache to be of use to later reads.
                let max_bytes = match client.cache_bytes {
                    0 => MAX_MERGED,
                    limit => limit.min(MAX_MERGED),
                };
                let flight = read
                    .pending
                    .flight(read.id, max_bytes, |range| {
                        let key = RangeKey {
                            start: range.start,
                            end: range.end,
                            ..key.clone()
                        };
                        let data = client.clone().load(key.clone());
                        Flight::start(key, async move {
                            let data = data.await;
                            if data.is_err() {
                                failures.add();
                            }
                            data
                        })
                    })
                    .ok_or_else(|| VortexError::external(Failure::Temporary))?;
                let data = flight.data.clone().await;
                let data = data.map_err(VortexError::external)?;
                flight.key.part(&data, &key)
            };
            Ok(aligned(data, alignment))
        }
        .boxed()
    }
}

/// Returns `data` zero-copy when it is already suitably aligned and does not pin a much larger
/// coalesced range; otherwise copies into a buffer of its own.
fn aligned(data: ByteBuffer, alignment: Alignment) -> BufferHandle {
    if data.is_aligned(alignment) && data.backing_capacity() <= data.len().saturating_mul(2) {
        return BufferHandle::new_host(data.aligned(alignment));
    }
    BufferHandle::new_host(ByteBuffer::copy_from_aligned(data.as_slice(), alignment))
}

impl RemoteReader {
    fn key(&self, offset: u64, length: usize) -> Option<RangeKey> {
        let end = offset.checked_add(length as u64)?;
        (length <= MAX_RANGE && end <= self.identity.size).then(|| RangeKey {
            object: self.object.clone(),
            identity: self.identity.clone(),
            start: offset,
            end,
        })
    }
}

impl VortexReadAt for RemoteReader {
    fn concurrency(&self) -> usize {
        4
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let size = self.identity.size;
        async move { Ok(size) }.boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let client = self.client.clone();
        let key = self.key(offset, length);
        async move {
            if length == 0 {
                return Ok(BufferHandle::new_host(ByteBuffer::empty()));
            }
            let key = key.ok_or_else(|| VortexError::external(Failure::Limit))?;
            let data = client.load(key).await.map_err(VortexError::external)?;
            Ok(aligned(data, alignment))
        }
        .boxed()
    }
}

/// Opens a file with the end of it that came along with its identity. The end is not kept after
/// that, unless the cache has room for it.
#[derive(Clone)]
struct TailReader {
    reader: RemoteReader,
    tail: Option<ByteBuffer>,
}

impl VortexReadAt for TailReader {
    fn concurrency(&self) -> usize {
        self.reader.concurrency()
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        self.reader.size()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        if let Some(tail) = &self.tail
            && let Some(start) = offset.checked_sub(self.reader.identity.size - tail.len() as u64)
            && start + length as u64 <= tail.len() as u64
        {
            let start = start as usize;
            let data = aligned(tail.slice_unaligned(start..start + length), alignment);
            return async move { Ok(data) }.boxed();
        }
        self.reader.read_at(offset, length, alignment)
    }
}

impl Remote {
    fn origin(self: &Arc<Self>, object: &Arc<str>) -> Origin {
        Origin {
            client: Arc::as_ptr(self) as usize,
            object: object.clone(),
        }
    }

    /// Finds out which object a key has now, and reads its end with the same request where the
    /// server can do that and the cache does not have it.
    async fn open(&self, object: &str) -> Result<(Identity, Option<ByteBuffer>), Failure> {
        let cached = self.cache.lock().is_ok_and(|cache| {
            cache
                .entries
                .iter()
                .any(|(key, _)| key.object.as_ref() == object && key.end == key.identity.size)
        });
        let suffix = AtomicBool::new(!cached && !self.no_suffix.load(Ordering::Relaxed));
        let slot = if suffix.load(Ordering::Relaxed) {
            self.range_slots.acquire().await.ok()
        } else {
            None
        };
        let opened = self
            .retry(|| async {
                // Only the first attempt, in case it is the kind of range that fails.
                if !suffix.swap(false, Ordering::Relaxed) {
                    return Ok((self.discover(object).await?, None));
                }
                match self.fetch_tail(object).await {
                    Ok((identity, tail)) => Ok((identity, Some(tail))),
                    Err(Failure::InvalidResponse) => {
                        let identity = self.discover(object).await?;
                        // An empty object has no range at all.
                        if identity.size > 0 {
                            self.no_suffix.store(true, Ordering::Relaxed);
                        }
                        Ok((identity, None))
                    }
                    Err(error) => Err(error),
                }
            })
            .await;
        drop(slot);
        let (identity, tail) = opened?;
        if let Some(tail) = &tail
            && let Ok(mut cache) = self.cache.lock()
        {
            let key = RangeKey {
                object: object.into(),
                identity: identity.clone(),
                start: identity.size - tail.len() as u64,
                end: identity.size,
            };
            cache.insert(key, tail.clone(), self.cache_bytes);
        }
        Ok((identity, tail))
    }

    /// Reads the last `TAIL` bytes of an object, or all of a smaller one. A server that does not
    /// send exactly these gives `InvalidResponse`.
    async fn fetch_tail(&self, object: &str) -> Result<(Identity, ByteBuffer), Failure> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        match &self.store {
            Store::Http { client, base } => {
                let response = client
                    .get(object_url(base, object)?)
                    .header(RANGE, format!("bytes=-{TAIL}"))
                    .header(ACCEPT_ENCODING, "identity")
                    .send()
                    .await
                    .map_err(|_| Failure::Temporary)?;
                if response.status() == StatusCode::NOT_IMPLEMENTED {
                    return Err(Failure::InvalidResponse);
                }
                let tail = |size: u64| size.saturating_sub(TAIL)..size;
                let (size, etag) = validate_http(&response, tail, None)?;
                let identity = Identity {
                    size,
                    etag: Some(etag),
                    version: None,
                };
                let data = read_http(response, size.min(TAIL) as usize, &self.bytes).await?;
                Ok((identity, data))
            }
            Store::S3(store) => {
                let options = GetOptions {
                    range: Some(GetRange::Suffix(TAIL)),
                    ..Default::default()
                };
                let response = store
                    .client
                    .get_opts(&object_path(object)?, options)
                    .await
                    .map_err(|error| match store_error(&error, false) {
                        Failure::Temporary if is_range_error(&error.to_string()) => {
                            Failure::InvalidResponse
                        }
                        code => code,
                    })?;
                let identity = s3_identity(&response.meta)?;
                let size = identity.size;
                if response.range != (size.saturating_sub(TAIL)..size) {
                    return Err(Failure::InvalidResponse);
                }
                let data = read_s3(response, size.min(TAIL) as usize, &self.bytes).await?;
                Ok((identity, data))
            }
        }
    }

    fn cached(&self, key: &RangeKey) -> Option<ByteBuffer> {
        let cache = self.cache.lock().ok()?;
        let (range, data) = cache.entries.iter().find(|(range, _)| range.covers(key))?;
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
        Some(range.part(data, key))
    }

    /// Returns the bytes of a range from the cache, from a request in flight that covers it, or
    /// from a new request.
    async fn load(self: Arc<Self>, key: RangeKey) -> RangeResult {
        let (range, future): (RangeKey, SharedRange) = {
            let mut cache = self.cache.lock().map_err(|_| Failure::Temporary)?;
            if let Some((range, data)) = cache.entries.iter().find(|(range, _)| range.covers(&key))
            {
                self.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(range.part(data, &key));
            }
            // Readers that nobody uses may still hold on to a request that has failed.
            cache.flights.retain(|_, flight| {
                let flight = flight.upgrade();
                flight.is_some_and(|flight| !matches!(flight.peek(), Some(Err(_))))
            });
            let flight = cache
                .flights
                .iter()
                .find(|(range, _)| range.covers(&key))
                .and_then(|(range, flight)| Some((range.clone(), flight.upgrade()?)));
            if let Some(flight) = flight {
                flight
            } else {
                let client = self.clone();
                let request = key.clone();
                let shared = async move {
                    // Queued reads do not spend their retry budget.
                    let slot = client.range_slots.acquire().await;
                    let result = client.retry(|| client.fetch(&request)).await;
                    drop(slot);
                    if let Ok(data) = &result
                        && let Ok(mut cache) = client.cache.lock()
                    {
                        cache.insert(request, data.clone(), client.cache_bytes);
                    }
                    result
                }
                .boxed()
                .fuse()
                .shared();
                if let Some(weak) = shared.downgrade() {
                    cache.flights.insert(key.clone(), weak);
                }
                (key.clone(), shared)
            }
        };
        let data = future.await?;
        Ok(range.part(&data, &key))
    }

    async fn retry<T, F: Future<Output = Result<T, Failure>>>(
        &self,
        mut operation: impl FnMut() -> F,
    ) -> Result<T, Failure> {
        tokio::time::timeout(self.timeout, async {
            for attempt in 0..MAX_ATTEMPTS {
                let result = operation().await;
                if !matches!(result, Err(Failure::Temporary)) || attempt + 1 == MAX_ATTEMPTS {
                    return result;
                }
                let jitter = self.requests.load(Ordering::Relaxed).wrapping_mul(17) % 31;
                tokio::time::sleep(Duration::from_millis((25 << attempt) + jitter)).await;
            }
            Err(Failure::Temporary)
        })
        .await
        .unwrap_or(Err(Failure::Temporary))
    }

    async fn discover(&self, object: &str) -> Result<Identity, Failure> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        match &self.store {
            Store::Http { client, base } => {
                let response = client
                    .get(object_url(base, object)?)
                    .header(RANGE, "bytes=0-0")
                    .header(ACCEPT_ENCODING, "identity")
                    .send()
                    .await
                    .map_err(|_| Failure::Temporary)?;
                let (size, etag) = validate_http(&response, |_| 0..1, None)?;
                read_http(response, 1, &self.bytes).await?;
                Ok(Identity {
                    size,
                    etag: Some(etag),
                    version: None,
                })
            }
            Store::S3(store) => {
                let meta = store
                    .client
                    .head(&object_path(object)?)
                    .await
                    .map_err(|error| store_error(&error, false))?;
                s3_identity(&meta)
            }
        }
    }

    async fn fetch(&self, key: &RangeKey) -> RangeResult {
        self.requests.fetch_add(1, Ordering::Relaxed);
        let range = key.start..key.end;
        let length = (range.end - range.start) as usize;
        match &self.store {
            Store::Http { client, base } => {
                let etag = key.identity.etag.as_ref().ok_or(Failure::InvalidResponse)?;
                let response = client
                    .get(object_url(base, &key.object)?)
                    .header(RANGE, format!("bytes={}-{}", range.start, range.end - 1))
                    .header(IF_MATCH, etag)
                    .header(ACCEPT_ENCODING, "identity")
                    .send()
                    .await
                    .map_err(|_| Failure::Temporary)?;
                validate_http(&response, |_| range, Some(&key.identity))?;
                read_http(response, length, &self.bytes).await
            }
            Store::S3(store) => {
                let response = store
                    .client
                    .get_opts(
                        &object_path(&key.object)?,
                        GetOptions {
                            range: Some(GetRange::Bounded(range.clone())),
                            if_match: key.identity.etag.clone(),
                            version: key.identity.version.clone(),
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|error| match store_error(&error, false) {
                        Failure::NotFound => Failure::Changed,
                        code => code,
                    })?;
                if response.meta.size != key.identity.size
                    || key
                        .identity
                        .etag
                        .as_ref()
                        .is_some_and(|etag| Some(etag) != response.meta.e_tag.as_ref())
                    || key
                        .identity
                        .version
                        .as_ref()
                        .is_some_and(|version| Some(version) != response.meta.version.as_ref())
                {
                    return Err(Failure::Changed);
                }
                if response.range != range {
                    return Err(Failure::InvalidResponse);
                }
                read_s3(response, length, &self.bytes).await
            }
        }
    }
}

/// The key as it is. `Path::from` would percent-encode some characters in the stored key, which
/// `check_key` allows.
fn object_path(key: &str) -> Result<Path, Failure> {
    Path::parse(key).map_err(|_| Failure::InvalidResponse)
}

fn object_url(base: &Url, object: &str) -> Result<Url, Failure> {
    let mut url = base.clone();
    url.path_segments_mut()
        .map_err(|_| Failure::InvalidResponse)?
        .pop_if_empty()
        .extend(object.split('/'));
    Ok(url)
}

/// Checks a response with a part of an object. `range` gives the part from the size of the object.
fn validate_http(
    response: &reqwest::Response,
    range: impl FnOnce(u64) -> Range<u64>,
    expected: Option<&Identity>,
) -> Result<(u64, String), Failure> {
    let status = response.status();
    match status {
        StatusCode::PARTIAL_CONTENT => {}
        StatusCode::PRECONDITION_FAILED => return Err(Failure::Changed),
        StatusCode::NOT_FOUND => {
            return Err(if expected.is_some() {
                Failure::Changed
            } else {
                Failure::NotFound
            });
        }
        StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => return Err(Failure::Permission),
        StatusCode::TOO_MANY_REQUESTS => return Err(Failure::Temporary),
        _ if status.is_server_error() => return Err(Failure::Temporary),
        _ => return Err(Failure::InvalidResponse),
    }
    let headers = response.headers();
    if headers
        .get(CONTENT_ENCODING)
        .is_some_and(|value| value.as_bytes() != b"identity")
    {
        return Err(Failure::InvalidResponse);
    }
    let range_header = headers
        .get(CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .ok_or(Failure::InvalidResponse)?;
    let (interval, size) = range_header
        .strip_prefix("bytes ")
        .and_then(|value| value.split_once('/'))
        .ok_or(Failure::InvalidResponse)?;
    let (start, end) = interval.split_once('-').ok_or(Failure::InvalidResponse)?;
    let parsed = |value: &str| value.parse::<u64>().map_err(|_| Failure::InvalidResponse);
    let size = parsed(size)?;
    let range = range(size);
    if parsed(start)? != range.start
        || parsed(end)?.checked_add(1) != Some(range.end)
        || size < range.end
    {
        return Err(Failure::InvalidResponse);
    }
    if let Some(length) = headers.get(CONTENT_LENGTH) {
        let length = length.to_str().map_err(|_| Failure::InvalidResponse)?;
        if parsed(length)? != range.end - range.start {
            return Err(Failure::InvalidResponse);
        }
    }
    let etag = headers
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .filter(|etag| strong_etag(etag))
        .ok_or(Failure::InvalidResponse)?;
    if expected
        .is_some_and(|identity| identity.size != size || identity.etag.as_deref() != Some(etag))
    {
        return Err(Failure::Changed);
    }
    Ok((size, etag.into()))
}

fn strong_etag(value: &str) -> bool {
    value.len() <= 1024
        && value
            .strip_prefix('"')
            .and_then(|value| value.strip_suffix('"'))
            .is_some_and(|opaque| {
                opaque
                    .bytes()
                    .all(|byte| matches!(byte, 0x21 | 0x23..=0x7e))
            })
}

async fn read_http(
    mut response: reqwest::Response,
    length: usize,
    measured: &AtomicU64,
) -> RangeResult {
    let mut bytes = ByteBufferMut::with_capacity_aligned(length, Alignment::DEFAULT_ALIGNMENT);
    while let Some(chunk) = response.chunk().await.map_err(|_| Failure::Temporary)? {
        measured.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        if bytes.len().saturating_add(chunk.len()) > length {
            return Err(Failure::InvalidResponse);
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != length {
        return Err(Failure::Temporary);
    }
    Ok(bytes.freeze())
}

fn s3_identity(meta: &ObjectMeta) -> Result<Identity, Failure> {
    let etag = meta.e_tag.clone().filter(|etag| strong_etag(etag));
    if etag.is_none() && meta.version.is_none() {
        return Err(Failure::InvalidResponse);
    }
    Ok(Identity {
        size: meta.size,
        etag,
        version: meta.version.clone(),
    })
}

async fn read_s3(response: GetResult, length: usize, measured: &AtomicU64) -> RangeResult {
    let mut stream = response.into_stream();
    let mut bytes = ByteBufferMut::with_capacity_aligned(length, Alignment::DEFAULT_ALIGNMENT);
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| Failure::Temporary)?;
        measured.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        if bytes.len().saturating_add(chunk.len()) > length {
            return Err(Failure::InvalidResponse);
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != length {
        return Err(Failure::Temporary);
    }
    Ok(bytes.freeze())
}

/// Whether a store refused a range, or sent something else. The client has no type for this.
/// Other errors are tried again, without the range.
fn is_range_error(text: &str) -> bool {
    [
        "status code: 400",
        "status code: 416",
        "status code: 501",
        "Received non-partial response",
        "Content-Range header",
        "CONTENT_RANGE header",
        "Requested ",
    ]
    .iter()
    .any(|marker| text.contains(marker))
}

fn store_error(error: &object_store::Error, writing: bool) -> Failure {
    match error {
        object_store::Error::NotFound { .. } => Failure::NotFound,
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => Failure::Permission,
        object_store::Error::AlreadyExists { .. } => Failure::Exists,
        object_store::Error::Precondition { .. } if writing => Failure::Exists,
        object_store::Error::Precondition { .. } | object_store::Error::NotModified { .. } => {
            Failure::Changed
        }
        object_store::Error::InvalidPath { .. } | object_store::Error::NotSupported { .. } => {
            Failure::InvalidResponse
        }
        _ => {
            let text = error.to_string();
            if is_auth_error(&text) {
                Failure::Permission
            } else if text.contains("NoSuchBucket") {
                Failure::NotFound
            } else {
                Failure::Temporary
            }
        }
    }
}

pub(super) fn is_auth_error(text: &str) -> bool {
    [
        "ExpiredToken",
        "InvalidToken",
        "InvalidAccessKeyId",
        "SignatureDoesNotMatch",
        "AccessDenied",
        "status: 401",
        "status: 403",
    ]
    .iter()
    .any(|needle| text.contains(needle))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn register(reads: &[(u64, u64, bool)]) -> (Arc<PendingReads>, Vec<Registration>) {
        let pending = Arc::new(PendingReads::default());
        let registrations = reads
            .iter()
            .map(|&(start, end, polled)| {
                let read = pending.register(start, end);
                if let Some(entry) = pending.lock().reads.get_mut(&read.id) {
                    entry.polled = polled;
                }
                read
            })
            .collect();
        (pending, registrations)
    }

    fn merged(reads: &[(u64, u64, bool)], first: usize) -> (Range<u64>, usize) {
        let (pending, registrations) = register(reads);
        let (range, members) =
            pending
                .lock()
                .merge(registrations[first].id, reads[first].1, MAX_MERGED);
        (range, members.len())
    }

    #[test]
    fn merges_adjacent_and_duplicate_reads_in_both_directions() {
        let reads = [
            (0, 10, false),
            (10, 20, true),
            (10, 20, false),
            (30, 40, false),
        ];
        assert_eq!(merged(&reads, 1), (0..40, 4));
    }

    #[test]
    fn bounds_gaps_unpolled_reads_and_total_size() {
        const K: u64 = 1024;
        assert_eq!(merged(&[(0, K, true), (66 * K, 67 * K, true)], 0).0, 0..K);
        // Large neighbors are merged only when somebody waits for them.
        assert_eq!(merged(&[(0, K, true), (K, 101 * K, false)], 0).0, 0..K);
        assert_eq!(merged(&[(0, K, true), (K, 101 * K, true)], 0).0, 0..101 * K);
        assert_eq!(merged(&[(0, K, true), (K, 1025 * K, true)], 0).0, 0..K);
        // A single large segment is never split.
        assert_eq!(merged(&[(0, 4096 * K, true)], 0).0, 0..4096 * K);
    }

    #[test]
    fn dropped_reads_leave_the_registry() {
        let (pending, registrations) = register(&[(0, 10, false), (10, 20, true)]);
        drop(registrations);
        assert!(pending.lock().reads.is_empty());
    }
}
