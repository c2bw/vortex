use std::borrow::Cow;
use std::collections::HashSet;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use futures::{StreamExt, TryStreamExt, stream};
use object_store::aws::{AmazonS3, AwsAuthorizer};
use object_store::client::{HttpClient, HttpRequest};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, GetOptions, MultipartId, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use quick_xml::{Reader, events::Event};
use reqwest::{Client, StatusCode, Url};
use rustler::{Atom, Encoder, Env, LocalPid, Resource, ResourceArc, Term};
use serde::{Deserialize, Serialize};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::{Semaphore, SemaphorePermit};

use super::{Changing, Failure, MAX_RANGE, Storage, Store, check_key, object_path, store_error};
use crate::hooks::{self, Fault};
use crate::policy::{self, Policy};
use crate::{Array, atoms, local, request, stats};

const MIN_PART: usize = 5 * 1024 * 1024;
const MAX_PARTS: u64 = 10_000;
const MAX_CONCURRENCY: usize = 16;
const MAX_RESPONSE: usize = 64 * 1024;
const WRITE_ID: &str = "vortex-write-id";
const STAGE_PREFIX: &str = ".vortex-stage-";

static ACTIVE_STAGES: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

// Match object_store's encoding of a Path in a URL.
const QUERY_ENCODING: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
const PATH_ENCODING: &AsciiSet = &QUERY_ENCODING.remove(b'/');
static UPLOAD_SLOTS: Semaphore = Semaphore::const_new(16);

pub(super) struct S3 {
    pub(super) client: AmazonS3,
    http: HttpClient,
    endpoint: Url,
    bucket: String,
    region: String,
    pub(super) credentials: Arc<super::Credentials>,
    requests: Arc<AtomicU64>,
    pub(super) pending_uploads: AtomicU64,
    pub(super) cleanup_failures: AtomicU64,
}

impl S3 {
    pub(super) fn new(
        client: AmazonS3,
        http: Client,
        endpoint: Url,
        bucket: String,
        region: String,
        credentials: Arc<super::Credentials>,
        requests: Arc<AtomicU64>,
    ) -> Self {
        Self {
            client,
            http: HttpClient::new(http),
            endpoint,
            bucket,
            region,
            credentials,
            requests,
            pending_uploads: AtomicU64::new(0),
            cleanup_failures: AtomicU64::new(0),
        }
    }

    async fn publish(
        self: &Arc<Self>,
        path: Path,
        mut file: File,
        bytes: u64,
        options: WriteOptions,
        publishing: &AtomicBool,
    ) -> Result<(), Atom> {
        let attributes: Attributes = [(
            Attribute::Metadata(WRITE_ID.into()),
            options.write_id.clone(),
        )]
        .into_iter()
        .collect();

        if bytes <= options.threshold {
            let mut payload = vec![0; usize::try_from(bytes).map_err(|_| atoms::resource_limit())?];
            file.read_exact(&mut payload)
                .await
                .map_err(|error| local::io_error(&error))?;
            let mode = if options.overwrite {
                PutMode::Overwrite
            } else {
                PutMode::Create
            };

            publishing.store(true, Ordering::Release);
            self.requests.fetch_add(1, Ordering::Relaxed);
            let result = self
                .client
                .put_opts(
                    &path,
                    payload.into(),
                    PutOptions {
                        mode,
                        attributes,
                        ..Default::default()
                    },
                )
                .await;
            return match result {
                Ok(_) => Ok(()),
                Err(error) => {
                    let failure = store_error(&error, !options.overwrite);
                    self.resolve(&path, &options.write_id, bytes, ambiguous(failure))
                        .await
                }
            };
        }

        let part_size = options.part_size;
        let part_count = bytes.div_ceil(part_size as u64);
        if part_count > MAX_PARTS {
            return Err(atoms::resource_limit());
        }

        let slot = UPLOAD_SLOTS.try_acquire().map_err(|_| atoms::busy())?;
        self.requests.fetch_add(1, Ordering::Relaxed);
        let id = self
            .client
            .create_multipart_opts(
                &path,
                PutMultipartOptions {
                    attributes,
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| store_error(&error, false).code())?;
        self.pending_uploads.fetch_add(1, Ordering::Relaxed);
        let mut upload = Upload {
            s3: self.clone(),
            path,
            id,
            slot: Some(slot),
        };

        // Reads one part after the other and sends several at once, so that no more parts than
        // that are in memory. The first error drops the others, and the upload is aborted.
        let read = stream::try_unfold((file, 0, bytes), |(mut file, index, left)| async move {
            if left == 0 {
                return Ok(None);
            }
            let length = left.min(part_size as u64) as usize;
            let mut payload = vec![0; length];
            file.read_exact(&mut payload)
                .await
                .map_err(|error| local::io_error(&error))?;
            Ok(Some((
                (index, payload),
                (file, index + 1, left - length as u64),
            )))
        });
        let mut parts: Vec<(usize, PartId)> = read
            .map_ok(|(index, payload)| {
                let upload = &upload;
                async move {
                    self.requests.fetch_add(1, Ordering::Relaxed);
                    self.client
                        .put_part(&upload.path, &upload.id, index, payload.into())
                        .await
                        .map(|part| (index, part))
                        .map_err(|error| store_error(&error, false).code())
                }
            })
            .try_buffer_unordered(options.concurrency)
            .try_collect()
            .await?;
        parts.sort_unstable_by_key(|(index, _)| *index);
        let parts = parts.into_iter().map(|(_, part)| part).collect();

        let result = self
            .complete(&upload, parts, options.overwrite, publishing)
            .await;
        let result = match result {
            Ok(()) => Ok(()),
            Err(failure) => {
                self.resolve(&upload.path, &options.write_id, bytes, failure)
                    .await
            }
        };

        if result.is_ok() {
            upload.finished();
        }
        // On errors and cancellation, the guard aborts exactly this upload ID.
        result
    }

    async fn complete(
        &self,
        upload: &Upload,
        parts: Vec<PartId>,
        overwrite: bool,
        publishing: &AtomicBool,
    ) -> Result<(), Failure> {
        let payload = CompleteRequest {
            parts: parts
                .into_iter()
                .enumerate()
                .map(|(index, part)| CompletePart {
                    number: index + 1,
                    etag: part.content_id,
                })
                .collect(),
        };
        let body = quick_xml::se::to_string(&payload).map_err(|_| Failure::InvalidResponse)?;
        let uri = format!(
            "{}/{}/{}?uploadId={}",
            self.endpoint.as_str().trim_end_matches('/'),
            utf8_percent_encode(&self.bucket, QUERY_ENCODING),
            utf8_percent_encode(upload.path.as_ref(), PATH_ENCODING),
            utf8_percent_encode(&upload.id, QUERY_ENCODING),
        );
        let mut request = HttpRequest::new(body.into());
        *request.uri_mut() = uri.parse().map_err(|_| Failure::InvalidResponse)?;
        *request.method_mut() = reqwest::Method::POST;
        request.headers_mut().insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/xml"),
        );
        if !overwrite {
            request.headers_mut().insert(
                reqwest::header::IF_NONE_MATCH,
                reqwest::header::HeaderValue::from_static("*"),
            );
        }
        self.authorize(&mut request).await?;

        publishing.store(true, Ordering::Release);
        self.requests.fetch_add(1, Ordering::Relaxed);
        let response = self
            .http
            .execute(request)
            .await
            .map_err(|_| Failure::CommitUnknown)?;
        let status = response.status();
        match status {
            StatusCode::PRECONDITION_FAILED if !overwrite => return Err(Failure::Exists),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => return Err(Failure::Permission),
            StatusCode::BAD_REQUEST | StatusCode::CONFLICT => {
                let mut body = Vec::new();
                let mut chunks = response.into_body().bytes_stream();
                while let Some(chunk) = chunks.next().await {
                    let Ok(chunk) = chunk else {
                        break;
                    };
                    if body.len().saturating_add(chunk.len()) > MAX_RESPONSE {
                        break;
                    }
                    body.extend_from_slice(&chunk);
                }
                if let Ok(text) = std::str::from_utf8(&body)
                    && super::is_auth_error(text)
                {
                    return Err(Failure::Permission);
                }
                return Err(Failure::InvalidResponse);
            }
            StatusCode::OK => {}
            _ => return Err(Failure::CommitUnknown),
        }

        // S3 can report a failed completion in the body of an HTTP 200 response.
        let mut body = Vec::new();
        let mut chunks = response.into_body().bytes_stream();
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk.map_err(|_| Failure::CommitUnknown)?;
            if body.len().saturating_add(chunk.len()) > MAX_RESPONSE {
                return Err(Failure::CommitUnknown);
            }
            body.extend_from_slice(&chunk);
        }
        completion_body(&body, overwrite)
    }

    async fn resolve(
        &self,
        path: &Path,
        write_id: &str,
        bytes: u64,
        failure: Failure,
    ) -> Result<(), Atom> {
        if failure == Failure::CommitUnknown
            && matches!(self.published_size(path, write_id).await, Ok(Some(size)) if size == bytes)
        {
            return Ok(());
        }
        Err(failure.code())
    }

    async fn published_size(&self, path: &Path, write_id: &str) -> Result<Option<u64>, Failure> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        let result = self
            .client
            .get_opts(
                path,
                GetOptions {
                    head: true,
                    ..Default::default()
                },
            )
            .await;
        match result {
            Ok(result) => Ok(result
                .attributes
                .get(&Attribute::Metadata(WRITE_ID.into()))
                .filter(|value| value.as_ref() == write_id)
                .map(|_| result.meta.size)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(store_error(&error, false)),
        }
    }

    async fn delete(&self, path: &Path) -> Result<(), Failure> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        match self.client.delete(path).await {
            Ok(()) => Ok(()),
            Err(error) => deleted(&error),
        }
    }
}

/// S3 confirms the deletion of an absent object, but some servers answer that it is missing. Any
/// other 404, such as that of a missing bucket, is an error: nothing shows that the object is gone.
fn deleted(error: &object_store::Error) -> Result<(), Failure> {
    if let object_store::Error::NotFound { source, .. } = error
        && source.to_string().contains("<Code>NoSuchKey</Code>")
    {
        return Ok(());
    }
    Err(match store_error(error, false) {
        // A 409 or 412 says that the server was busy with the object, not that it exists.
        Failure::Exists | Failure::Changed => Failure::Temporary,
        failure => failure,
    })
}

fn ambiguous(failure: Failure) -> Failure {
    if failure == Failure::Temporary {
        Failure::CommitUnknown
    } else {
        failure
    }
}

#[derive(Serialize)]
#[serde(rename = "CompleteMultipartUpload")]
struct CompleteRequest {
    #[serde(rename = "Part")]
    parts: Vec<CompletePart>,
}

#[derive(Serialize)]
struct CompletePart {
    #[serde(rename = "PartNumber")]
    number: usize,
    #[serde(rename = "ETag")]
    etag: String,
}

#[derive(Deserialize)]
struct CompleteResult {
    #[serde(rename = "ETag")]
    etag: String,
}

#[derive(Deserialize)]
struct CompleteError {
    #[serde(rename = "Code")]
    code: String,
}

fn completion_body(body: &[u8], overwrite: bool) -> Result<(), Failure> {
    let mut reader = Reader::from_reader(body);
    reader.config_mut().trim_text(true);
    loop {
        match reader.read_event() {
            Ok(Event::Decl(_) | Event::Comment(_)) => {}
            Ok(Event::Start(start))
                if start.local_name().as_ref() == b"CompleteMultipartUploadResult" =>
            {
                let result = quick_xml::de::from_reader::<_, CompleteResult>(body)
                    .map_err(|_| Failure::CommitUnknown)?;
                return if result.etag.is_empty() {
                    Err(Failure::CommitUnknown)
                } else {
                    Ok(())
                };
            }
            Ok(Event::Start(start)) if start.local_name().as_ref() == b"Error" => {
                let error = quick_xml::de::from_reader::<_, CompleteError>(body)
                    .map_err(|_| Failure::CommitUnknown)?;
                return Err(match error.code.as_str() {
                    "PreconditionFailed" if !overwrite => Failure::Exists,
                    "AccessDenied" => Failure::Permission,
                    "InvalidPart"
                    | "InvalidPartOrder"
                    | "EntityTooSmall"
                    | "ConditionalRequestConflict" => Failure::InvalidResponse,
                    _ => Failure::CommitUnknown,
                });
            }
            _ => return Err(Failure::CommitUnknown),
        }
    }
}

struct Upload {
    s3: Arc<S3>,
    path: Path,
    id: MultipartId,
    slot: Option<SemaphorePermit<'static>>,
}

impl Upload {
    fn finished(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.s3.pending_uploads.fetch_sub(1, Ordering::Relaxed);
            drop(slot);
        }
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            let (s3, path, id) = (self.s3.clone(), self.path.clone(), self.id.clone());

            // Transfer admission to cleanup, including on owner death and deadline expiry.
            tokio::spawn(async move {
                let _slot = slot;
                s3.requests.fetch_add(1, Ordering::Relaxed);
                let result = s3.client.abort_multipart(&path, &id).await;
                if !matches!(result, Ok(()) | Err(object_store::Error::NotFound { .. })) {
                    s3.cleanup_failures.fetch_add(1, Ordering::Relaxed);
                }
                s3.pending_uploads.fetch_sub(1, Ordering::Relaxed);
            });
        }
    }
}

struct WriteOptions {
    overwrite: bool,
    threshold: u64,
    part_size: usize,
    write_id: String,
    staging_dir: Option<PathBuf>,
    max_staging_bytes: Option<u64>,
    /// Parts of one upload that are sent at the same time.
    concurrency: usize,
}

type Settings = (bool, u64, usize, String, Option<String>, Option<u64>, usize);

impl WriteOptions {
    fn decode(settings: Settings) -> Result<Self, Atom> {
        let (
            overwrite,
            threshold,
            part_size,
            write_id,
            staging_dir,
            max_staging_bytes,
            concurrency,
        ) = settings;
        if threshold > MAX_RANGE as u64
            || !(MIN_PART..=MAX_RANGE).contains(&part_size)
            || !(1..=MAX_CONCURRENCY).contains(&concurrency)
        {
            return Err(atoms::resource_limit());
        }
        if max_staging_bytes == Some(0) {
            return Err(atoms::resource_limit());
        }
        let staging_dir = match staging_dir {
            Some(dir) => Some(validate_staging_dir(&dir)?),
            None => None,
        };
        validate_write_id(&write_id)?;
        Ok(Self {
            overwrite,
            threshold,
            part_size,
            write_id,
            staging_dir,
            max_staging_bytes,
            concurrency,
        })
    }
}

fn validate_staging_dir(dir: &str) -> Result<PathBuf, Atom> {
    if dir.is_empty() || dir.len() > 4096 || dir.contains('\0') {
        return Err(atoms::io());
    }
    Ok(PathBuf::from(dir))
}

struct OwnedStageDir(tempfile::TempDir);

impl OwnedStageDir {
    fn create(staging_dir: Option<&std::path::Path>) -> Result<Self, Atom> {
        if hooks::fault(Fault::StageFull) {
            return Err(atoms::resource_limit());
        }
        let mut builder = tempfile::Builder::new();
        builder.prefix(STAGE_PREFIX);
        let dir = match staging_dir {
            Some(base) => {
                let meta = std::fs::metadata(base).map_err(|error| local::io_error(&error))?;
                if !meta.is_dir() {
                    return Err(atoms::io());
                }
                builder.tempdir_in(base)
            }
            None => builder.tempdir(),
        }
        .map_err(|error| local::io_error(&error))?;
        if let Ok(mut active) = ACTIVE_STAGES.lock() {
            active.insert(dir.path().to_path_buf());
        }
        Ok(Self(dir))
    }

    fn path(&self) -> &std::path::Path {
        self.0.path()
    }
}

impl Drop for OwnedStageDir {
    fn drop(&mut self) {
        if let Ok(mut active) = ACTIVE_STAGES.lock() {
            active.remove(self.0.path());
        }
    }
}

fn validate_write_id(write_id: &str) -> Result<(), Atom> {
    if write_id.len() == 32
        && write_id
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        Ok(())
    } else {
        Err(atoms::io())
    }
}

fn s3(storage: &Storage) -> Result<Arc<S3>, Atom> {
    match &storage.get()?.store {
        Store::S3(s3) => Ok(s3.clone()),
        Store::Http { .. } => Err(atoms::unsupported_operation()),
    }
}

#[rustler::nif]
fn storage_write(
    env: Env,
    storage: ResourceArc<Storage>,
    key: String,
    array: ResourceArc<Array>,
    (settings, policy): (Settings, policy::Settings),
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let client = s3(&storage)?;
    check_key(&key)?;
    let path = object_path(&key).map_err(Failure::code)?;
    let options = WriteOptions::decode(settings)?;
    let policy = Policy::decode(policy)?;
    let changing = Changing(storage.get()?.origin(&key.as_str().into()));
    request::submit_publication(env, owner, timeout, |publishing| async move {
        let write_options = policy.options(array.0.dtype())?;
        let staging_dir = options.staging_dir.clone();
        let (stage_dir, temp) = tokio::task::spawn_blocking(move || -> Result<_, Atom> {
            let dir = OwnedStageDir::create(staging_dir.as_deref())?;
            let path = dir.path().join("object.vortex");
            let file = std::fs::OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&path)
                .map_err(|error| local::io_error(&error))?;
            Ok((dir, file))
        })
        .await
        .map_err(|_| atoms::internal())??;
        let _stage_guard = stage_dir;
        let mut file = File::from_std(temp);
        let summary = write_options
            .write(&mut file, array.0.to_array_stream())
            .await
            .map_err(local::read_error)?;
        let bytes = summary.size();
        if options.max_staging_bytes.is_some_and(|cap| bytes > cap) {
            return Err(atoms::resource_limit());
        }
        file.seek(SeekFrom::Start(0))
            .await
            .map_err(|error| local::io_error(&error))?;
        let _changing = changing;
        client
            .publish(path, file, bytes, options, &publishing)
            .await?;
        Ok((summary.row_count(), bytes))
    })
}

struct Stage(
    Mutex<Option<Arc<OwnedStageDir>>>,
    #[allow(dead_code)] stats::Tracked,
);

#[rustler::resource_impl]
impl Resource for Stage {
    const IMPLEMENTS_DESTRUCTOR: bool = true;

    fn destructor(self, _env: Env) {
        if let Ok(Some(directory)) = self.0.into_inner()
            && let Ok(executor) = request::executor()
        {
            executor.runtime.spawn_blocking(move || drop(directory));
        }
    }
}

#[rustler::nif(schedule = "DirtyIo")]
fn storage_stage(
    env: Env<'_>,
    storage: ResourceArc<Storage>,
    key: String,
    staging_dir: Option<String>,
) -> Term<'_> {
    let result: Result<_, Atom> = (|| {
        s3(&storage)?;
        check_key(&key)?;
        let base = match staging_dir {
            Some(dir) => Some(validate_staging_dir(&dir)?),
            None => None,
        };
        let directory = OwnedStageDir::create(base.as_deref())?;
        let path = directory.path().join("object.vortex");
        let path = path.to_str().ok_or_else(atoms::io)?.to_owned();
        Ok((
            ResourceArc::new(Stage(
                Mutex::new(Some(Arc::new(directory))),
                stats::Tracked::new(stats::Kind::Stage),
            )),
            path,
        ))
    })();
    result.encode(env)
}

#[rustler::nif(schedule = "DirtyIo")]
fn storage_stage_close(stage: ResourceArc<Stage>) -> Result<Atom, Atom> {
    let directory = stage.0.lock().map_err(|_| atoms::internal())?.take();
    drop(directory);
    Ok(atoms::ok())
}

#[rustler::nif(schedule = "DirtyIo")]
fn storage_cleanup_staging(dir: String) -> Result<(u64, u64), Atom> {
    let base = validate_staging_dir(&dir)?;
    let entries = std::fs::read_dir(&base).map_err(|error| local::io_error(&error))?;
    let active: HashSet<PathBuf> = ACTIVE_STAGES.lock().map_err(|_| atoms::internal())?.clone();
    let mut removed = 0u64;
    let mut bytes_reclaimed = 0u64;
    for entry in entries {
        let entry = entry.map_err(|error| local::io_error(&error))?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.starts_with(STAGE_PREFIX) {
            continue;
        }
        let path = entry.path();
        if active.contains(&path) {
            continue;
        }
        bytes_reclaimed = bytes_reclaimed.saturating_add(entry_bytes(&path));
        let outcome = if path.is_dir() {
            std::fs::remove_dir_all(&path)
        } else {
            std::fs::remove_file(&path)
        };
        match outcome {
            Ok(()) => removed += 1,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(local::io_error(&error)),
        }
    }
    Ok((removed, bytes_reclaimed))
}

fn entry_bytes(path: &std::path::Path) -> u64 {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return 0;
    };
    if meta.is_file() {
        return meta.len();
    }
    if meta.is_dir()
        && let Ok(children) = std::fs::read_dir(path)
    {
        return children.flatten().fold(0u64, |acc, child| {
            acc.saturating_add(entry_bytes(&child.path()))
        });
    }
    0
}

#[rustler::nif]
fn storage_publish_stage(
    env: Env,
    storage: ResourceArc<Storage>,
    key: String,
    staged: (ResourceArc<Stage>, (u64, u64)),
    settings: Settings,
    owner: request::Owner,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let (stage, summary) = staged;
    let client = s3(&storage)?;
    check_key(&key)?;
    let path = object_path(&key).map_err(Failure::code)?;
    let options = WriteOptions::decode(settings)?;
    if options.max_staging_bytes.is_some_and(|cap| summary.1 > cap) {
        return Err(atoms::resource_limit());
    }
    let directory = stage
        .0
        .lock()
        .map_err(|_| atoms::internal())?
        .clone()
        .ok_or_else(atoms::closed)?;
    let changing = Changing(storage.get()?.origin(&key.as_str().into()));
    request::submit_publication(env, owner, timeout, |publishing| async move {
        let file = File::open(directory.path().join("object.vortex"))
            .await
            .map_err(|error| local::io_error(&error))?;
        if file
            .metadata()
            .await
            .map_err(|error| local::io_error(&error))?
            .len()
            != summary.1
        {
            return Err(atoms::invalid_format());
        }
        let _changing = changing;
        client
            .publish(path, file, summary.1, options, &publishing)
            .await?;
        Ok(summary)
    })
}

#[rustler::nif]
fn storage_reconcile(
    env: Env,
    storage: ResourceArc<Storage>,
    key: String,
    write_id: String,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let client = s3(&storage)?;
    check_key(&key)?;
    validate_write_id(&write_id)?;
    let path = object_path(&key).map_err(Failure::code)?;
    request::submit(env, owner, timeout, async move {
        client
            .published_size(&path, &write_id)
            .await
            .map_err(Failure::code)
    })
}

/// Deletes one object. An absent object counts as deleted, so repeating this is safe.
#[rustler::nif]
fn storage_delete(
    env: Env,
    storage: ResourceArc<Storage>,
    key: String,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let remote = storage.get()?;
    let client = s3(&storage)?;
    check_key(&key)?;
    let path = object_path(&key).map_err(Failure::code)?;
    request::submit(env, owner, timeout, async move {
        let _changing = Changing(remote.origin(&key.as_str().into()));
        client.delete(&path).await.map_err(Failure::code)?;
        // The same bytes written again may get the same ETag, which would match these ranges.
        if let Ok(mut cache) = remote.cache.lock() {
            cache.forget(&key);
        }
        Ok(atoms::ok())
    })
}

/// The most objects that one listing returns, about 2,000 requests.
const MAX_LISTED: usize = 2_000_000;
/// A page has up to 1,000 keys of up to 1 KiB, which take three times that when encoded.
const MAX_PAGE: usize = 16 * 1024 * 1024;

/// Lists the keys that start with `prefix` and their sizes, in key order.
#[rustler::nif]
fn storage_list(
    env: Env,
    storage: ResourceArc<Storage>,
    prefix: String,
    max_objects: usize,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let remote = storage.get()?;
    let client = s3(&storage)?;
    let max_objects = max_objects.min(MAX_LISTED);
    request::submit(env, owner, timeout, async move {
        let mut listed = Vec::new();
        let mut next = None;
        loop {
            let page = remote
                .retry(|| client.list_page(&prefix, next.as_deref()))
                .await
                .map_err(Failure::code)?;
            let encoded = page.encoding.as_deref() == Some("url");
            for object in page.contents {
                let key = if encoded {
                    match form_decoded(&object.key).ok_or(atoms::io())? {
                        Cow::Borrowed(_) => object.key,
                        Cow::Owned(decoded) => decoded,
                    }
                } else {
                    object.key
                };
                // A server that ignored the prefix would make others' objects look like matches.
                if !key.starts_with(&prefix) {
                    return Err(atoms::io());
                }
                if listed.len() == max_objects {
                    return Err(atoms::resource_limit());
                }
                listed.push((key, object.size));
            }
            if !page.truncated {
                break;
            }
            // Without another token this would never end.
            if page.next.is_none() || page.next == next {
                return Err(atoms::io());
            }
            next = page.next;
        }
        listed.sort_unstable();
        Ok(listed)
    })
}

#[derive(Deserialize)]
struct Page {
    #[serde(rename = "Contents", default)]
    contents: Vec<Listed>,
    #[serde(rename = "EncodingType")]
    encoding: Option<String>,
    #[serde(rename = "IsTruncated", default)]
    truncated: bool,
    #[serde(rename = "NextContinuationToken")]
    next: Option<String>,
}

#[derive(Deserialize)]
struct Listed {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "Size")]
    size: u64,
}

/// A key as servers encode it for `encoding-type=url`, where `+` is a space.
fn form_decoded(key: &str) -> Option<Cow<'_, str>> {
    if !key.as_bytes().iter().any(|&b| b == b'+' || b == b'%') {
        return Some(Cow::Borrowed(key));
    }
    let replaced = if key.as_bytes().contains(&b'+') {
        Cow::Owned(key.replace('+', " "))
    } else {
        Cow::Borrowed(key)
    };
    let decoded = percent_decode_str(&replaced).decode_utf8().ok()?;
    Some(Cow::Owned(decoded.into_owned()))
}

impl S3 {
    /// One page of a listing. `object_store` could do it, but it fails when any key in the page
    /// has an empty segment, as `a//b` does, and drops the last `/` of others. Such keys are
    /// valid, and other programs create them.
    async fn list_page(&self, prefix: &str, token: Option<&str>) -> Result<Page, Failure> {
        let mut uri = format!(
            "{}/{}?encoding-type=url&list-type=2&prefix={}",
            self.endpoint.as_str().trim_end_matches('/'),
            utf8_percent_encode(&self.bucket, QUERY_ENCODING),
            utf8_percent_encode(prefix, QUERY_ENCODING),
        );
        if let Some(token) = token {
            uri.push_str("&continuation-token=");
            uri.extend(utf8_percent_encode(token, QUERY_ENCODING));
        }
        let mut request = HttpRequest::new(Vec::new().into());
        *request.uri_mut() = uri.parse().map_err(|_| Failure::InvalidResponse)?;
        self.authorize(&mut request).await?;

        self.requests.fetch_add(1, Ordering::Relaxed);
        let response = self
            .http
            .execute(request)
            .await
            .map_err(|_| Failure::Temporary)?;
        let status = response.status();
        let mut body = Vec::new();
        let mut chunks = response.into_body().bytes_stream();
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk.map_err(|_| Failure::Temporary)?;
            if body.len().saturating_add(chunk.len()) > MAX_PAGE {
                return Err(Failure::InvalidResponse);
            }
            body.extend_from_slice(&chunk);
        }
        match status {
            StatusCode::OK => {
                quick_xml::de::from_reader(body.as_slice()).map_err(|_| Failure::InvalidResponse)
            }
            StatusCode::NOT_FOUND => Err(Failure::NotFound),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(Failure::Permission),
            StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS => Err(Failure::Temporary),
            status if status.is_server_error() => Err(Failure::Temporary),
            _ if super::is_auth_error(&String::from_utf8_lossy(&body)) => Err(Failure::Permission),
            _ => Err(Failure::InvalidResponse),
        }
    }

    async fn authorize(&self, request: &mut HttpRequest) -> Result<(), Failure> {
        let credentials = self
            .client
            .credentials()
            .get_credential()
            .await
            .map_err(|_| Failure::Permission)?;
        AwsAuthorizer::new(&credentials, "s3", &self.region)
            .try_authorize(request, None)
            .map_err(|_| Failure::InvalidResponse)
    }
}

#[cfg(test)]
mod tests {
    use super::{Failure, Page, completion_body, deleted, form_decoded};

    #[test]
    fn only_a_missing_key_counts_as_deleted() {
        let not_found = |body: &str| object_store::Error::NotFound {
            path: "bucket/NoSuchKey.vortex".into(),
            source: format!("DELETE http://host/bucket/NoSuchKey.vortex - 404: {body}").into(),
        };
        assert_eq!(
            deleted(&not_found("<Error><Code>NoSuchKey</Code></Error>")),
            Ok(())
        );
        for body in ["<Error><Code>NoSuchBucket</Code></Error>", "", "not here"] {
            assert_eq!(deleted(&not_found(body)), Err(Failure::NotFound));
        }
    }

    #[test]
    fn listed_keys_are_exact() {
        let page: Page = quick_xml::de::from_str(
            "<ListBucketResult><IsTruncated>true</IsTruncated>\
             <Contents><Key>a&amp;b//c/</Key><LastModified>x</LastModified><Size>0</Size></Contents>\
             <Contents><Key> d </Key><Size>12</Size></Contents>\
             <EncodingType>url</EncodingType><NextContinuationToken>t+/=</NextContinuationToken>\
             </ListBucketResult>",
        )
        .unwrap();
        assert!(page.truncated);
        assert_eq!(page.next.as_deref(), Some("t+/="));
        assert_eq!(page.contents[0].key, "a&b//c/");
        assert_eq!((page.contents.len(), page.contents[1].size), (2, 12));
        let empty: Page = quick_xml::de::from_str("<ListBucketResult></ListBucketResult>").unwrap();
        assert!(empty.contents.is_empty() && !empty.truncated && empty.next.is_none());

        assert_eq!(
            form_decoded("a+b%2Bc%2525/%C3%A9%0A").as_deref(),
            Some("a b+c%25/é\n")
        );
        assert_eq!(form_decoded("%FF"), None);
    }

    #[test]
    fn completion_requires_a_result_and_handles_embedded_errors() {
        let response = br#"<?xml version="1.0"?><CompleteMultipartUploadResult><ETag>&quot;part-tag&quot;</ETag></CompleteMultipartUploadResult>"#;
        assert_eq!(completion_body(response, false), Ok(()));
        assert_eq!(completion_body(b"  \n<CompleteMultipartUploadResult><ETag>part-tag</ETag></CompleteMultipartUploadResult>", false), Ok(()));
        assert_eq!(
            completion_body(b"<Error><Code>PreconditionFailed</Code></Error>", false),
            Err(Failure::Exists)
        );
        assert_eq!(
            completion_body(b"<Error><Code>InternalError</Code></Error>", false),
            Err(Failure::CommitUnknown)
        );
        assert_eq!(
            completion_body(
                b"<CompleteMultipartUploadResult><ETag>part-tag</ETag>",
                false
            ),
            Err(Failure::CommitUnknown)
        );
    }
}
