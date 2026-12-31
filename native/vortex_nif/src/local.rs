use std::io::ErrorKind;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};

use rustler::{Atom, Binary, Encoder, Env, LocalPid, Resource, ResourceArc, Term};
use vortex::buffer::ByteBuffer;
use vortex::error::VortexError;
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::VortexReadAt;
use vortex::io::session::RuntimeSessionExt;
use vortex::io::std_file::FileReadAt;
use vortex::session::VortexSession;

use crate::shared_reads::{Failures, LocalSegments, OpenedSegments, Readers, WatchedReader};
use crate::{atoms, convert, engine, request, stats};

pub struct File {
    inner: Mutex<Option<Arc<Readers>>>,
    /// Whether queries share their readers.
    keep: bool,
    /// Reads the bytes of the file itself, for what the query engine does not read.
    reader: Mutex<Option<Arc<dyn VortexReadAt>>>,
    dtype: vortex::dtype::DType,
    rows: u64,
    split_bytes: OnceLock<u64>,
    /// See `engine::LOCAL_TAKE_SPLITS`. Remote files need more requests at a time to hide latency.
    pub take_splits: Option<usize>,
    _tracked: stats::Tracked,
}

#[rustler::resource_impl]
impl Resource for File {}

pub(crate) struct EncodedFile(pub(crate) ResourceArc<File>);

impl std::panic::UnwindSafe for EncodedFile {}
impl std::panic::RefUnwindSafe for EncodedFile {}

impl Encoder for EncodedFile {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        (
            self.0.clone(),
            self.0.rows,
            convert::schema(env, &self.0.dtype, 0),
        )
            .encode(env)
    }
}

impl File {
    /// Without `keep`, each query reads all it needs, and so notices that the file has changed.
    pub fn new(
        readers: Arc<Readers>,
        keep: bool,
        reader: Arc<dyn VortexReadAt>,
        take_splits: Option<usize>,
    ) -> ResourceArc<Self> {
        ResourceArc::new(Self {
            dtype: readers.file().dtype().clone(),
            rows: readers.file().row_count(),
            split_bytes: OnceLock::new(),
            take_splits,
            _tracked: stats::Tracked::new(stats::Kind::File),
            inner: Mutex::new(Some(readers)),
            keep,
            reader: Mutex::new(Some(reader)),
        })
    }

    pub fn lease(&self) -> Result<Arc<VortexFile>, Atom> {
        self.shared().map(|readers| readers.file().clone())
    }

    /// The file with the readers for a query.
    pub fn readers(&self) -> Result<Arc<Readers>, Atom> {
        let shared = self.shared()?;
        Ok(if self.keep { shared } else { shared.apart() })
    }

    fn shared(&self) -> Result<Arc<Readers>, Atom> {
        self.inner
            .lock()
            .map_err(|_| atoms::internal())?
            .clone()
            .ok_or_else(atoms::closed)
    }

    pub fn is_remote(&self) -> bool {
        self.take_splits.is_none()
    }

    /// See `engine::split_bytes`. The layout does not change, so it is computed once.
    pub fn split_bytes(&self, lease: &VortexFile) -> Result<u64, Atom> {
        if let Some(bytes) = self.split_bytes.get() {
            return Ok(*bytes);
        }
        let bytes = engine::split_bytes(lease).map_err(read_error)?;
        Ok(*self.split_bytes.get_or_init(|| bytes))
    }
}

pub fn io_error(error: &std::io::Error) -> Atom {
    match error.kind() {
        ErrorKind::NotFound => atoms::not_found(),
        ErrorKind::PermissionDenied => atoms::permission_denied(),
        ErrorKind::AlreadyExists => atoms::already_exists(),
        ErrorKind::UnexpectedEof => atoms::invalid_format(),
        ErrorKind::StorageFull => atoms::resource_limit(),
        _ if error.raw_os_error() == Some(28) => atoms::resource_limit(),
        _ => atoms::io(),
    }
}

pub fn read_error(error: VortexError) -> Atom {
    use std::error::Error;
    let mut source = error.source();
    while let Some(error) = source {
        if let Some(remote) = error.downcast_ref::<crate::remote::Failure>() {
            return remote.code();
        }
        if let Some(io) = error.downcast_ref::<std::io::Error>() {
            return io_error(io);
        }
        source = error.source();
    }
    // The pinned upstream exposes arithmetic failures as messages rather than error variants.
    // Translate only the specific messages and never return native text to the caller.
    let message = error.to_string();
    if message.contains(crate::guard::MESSAGE) {
        atoms::division_by_zero()
    } else if message.contains("integer division by zero or overflow in checked div") {
        // Zero divisors are rejected by the guard first, so this is MIN / -1.
        atoms::overflow()
    } else if message.contains("integer overflow in checked ") {
        atoms::overflow()
    } else {
        atoms::invalid_format()
    }
}

#[rustler::nif]
fn file_open_path(
    env: Env<'_>,
    path: String,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    if path.contains('\0') || path.len() > 4096 {
        return Err(atoms::io());
    }
    request::submit(env, owner, timeout, async move {
        let session = &request::executor()?.session;
        let reader: Arc<dyn VortexReadAt> =
            Arc::new(FileReadAt::open(Path::new(&path), session.handle()).map_err(read_error)?);
        let failures = Failures::default();
        let watched = WatchedReader {
            inner: reader.clone(),
            failures: failures.clone(),
        };
        let opened = Arc::new(OpenedSegments::default());
        let file = session
            .open_options()
            .with_segment_cache(opened.clone())
            .open(Arc::new(watched.clone()))
            .await
            .map_err(read_error)?;
        let local = LocalSegments::new(&file, watched, &opened, session.handle());
        let readers = Readers::kept_local(file, local);
        failures.watch(&readers);
        Ok(EncodedFile(File::new(
            readers,
            true,
            reader,
            Some(engine::LOCAL_TAKE_SPLITS),
        )))
    })
}

fn open_bytes(session: &VortexSession, bytes: ByteBuffer) -> Result<EncodedFile, Atom> {
    let file = engine::open_buffer(session, bytes.clone()).map_err(read_error)?;
    Ok(EncodedFile(File::new(
        Readers::kept(file, None),
        true,
        Arc::new(bytes),
        Some(engine::LOCAL_TAKE_SPLITS),
    )))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn file_open_buffer(
    env: Env<'_>,
    bytes: Binary,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    if bytes.len() > convert::MAX_INPUT_BYTES {
        return Err(atoms::resource_limit());
    }
    request::submit_with(env, owner, timeout, || {
        let bytes = ByteBuffer::from(bytes.as_slice().to_vec());
        async move {
            let session = &request::executor()?.session;
            open_bytes(session, bytes)
        }
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn file_open_buffer_sync(bytes: Binary<'_>) -> Result<EncodedFile, Atom> {
    request::caught(|| {
        if bytes.len() > convert::MAX_INPUT_BYTES {
            return Err(atoms::resource_limit());
        }
        let session = &request::executor()?.session;
        let bytes = ByteBuffer::copy_from(bytes.as_slice());
        open_bytes(session, bytes)
    })
}

#[rustler::nif]
fn file_count_unfiltered(
    file: ResourceArc<File>,
    range: Option<(u64, u64)>,
    limit: Option<u64>,
) -> Result<u64, Atom> {
    let lease = file.lease()?;
    let total = lease.row_count();
    let rows = match range {
        None => total,
        Some((start, count)) => {
            let clamped_start = start.min(total);
            let clamped_end = start.saturating_add(count).min(total);
            clamped_end - clamped_start
        }
    };
    Ok(rows.min(limit.unwrap_or(u64::MAX)))
}

#[rustler::nif]
fn file_info(env: Env<'_>, file: ResourceArc<File>) -> (u64, Term<'_>) {
    (file.rows, convert::schema(env, &file.dtype, 0))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn file_close(file: ResourceArc<File>) -> Result<Atom, Atom> {
    let readers = file.inner.lock().map_err(|_| atoms::internal())?.take();
    if let Some(readers) = readers {
        // Queries that still run have the file, but need not keep what others have read.
        readers.let_go();
    }
    let reader = file.reader.lock().map_err(|_| atoms::internal())?.take();
    drop(reader);
    Ok(atoms::ok())
}

struct Metadata(Vec<(String, ByteBuffer)>);

impl Encoder for Metadata {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        self.0
            .iter()
            .map(|(key, value)| (key, convert::binary(env, value.as_slice())))
            .collect::<Vec<_>>()
            .encode(env)
    }
}

/// Reads the metadata that the writer of a file attached to it.
#[rustler::nif]
fn file_metadata(
    env: Env<'_>,
    file: ResourceArc<File>,
    max_bytes: u64,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let lease = file.lease()?;
    let reader = file
        .reader
        .lock()
        .map_err(|_| atoms::internal())?
        .clone()
        .ok_or_else(atoms::closed)?;
    request::submit(env, owner, timeout, async move {
        let segments: Vec<_> = lease
            .footer()
            .metadata_segments()
            .map(|(key, segment)| (key.to_owned(), *segment))
            .collect();
        let bytes: u64 = segments
            .iter()
            .map(|(_, segment)| u64::from(segment.length))
            .sum();
        if bytes > max_bytes {
            return Err(atoms::resource_limit());
        }
        let mut metadata = Vec::with_capacity(segments.len());
        for (key, segment) in segments {
            let bytes = reader
                .read_at(
                    segment.offset,
                    segment.length as usize,
                    vortex::buffer::Alignment::none(),
                )
                .await
                .and_then(|handle| handle.try_into_host())
                .map_err(read_error)?
                .await
                .map_err(read_error)?;
            metadata.push((key, bytes));
        }
        metadata.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(Metadata(metadata))
    })
}

pub fn engine_error(error: engine::EngineError) -> Atom {
    match error {
        engine::EngineError::ResourceLimit => atoms::resource_limit(),
        engine::EngineError::OutOfBounds => atoms::out_of_bounds(),
        engine::EngineError::Overflow => atoms::overflow(),
        engine::EngineError::Cancelled => atoms::cancelled(),
        engine::EngineError::Internal => atoms::internal(),
        engine::EngineError::Vortex(err) => read_error(err),
    }
}

/// The `.vortex` files below a folder, sorted by path. Names that start with a dot are left out,
/// and so are names that are not UTF-8, which no path from Elixir can hold. Links are followed,
/// as `File.dir?/1` does. A folder that cannot be read counts as empty.
pub(crate) fn files_below(folder: String) -> Vec<String> {
    let mut files = Vec::new();
    let mut folders = vec![folder];
    while let Some(folder) = folders.pop() {
        let Ok(entries) = std::fs::read_dir(&folder) else {
            continue;
        };
        let separator = if folder.ends_with('/') { "" } else { "/" };
        for entry in entries.flatten() {
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            // Most file systems tell the type with the name, which saves asking for each file.
            let kind = match entry.file_type() {
                Ok(kind) if kind.is_symlink() => {
                    std::fs::metadata(entry.path()).map(|found| found.file_type())
                }
                kind => kind,
            };
            let Ok(kind) = kind else {
                continue;
            };
            let path = || format!("{folder}{separator}{name}");
            if kind.is_dir() {
                folders.push(path());
            } else if kind.is_file() && name.ends_with(".vortex") {
                files.push(path());
            }
        }
    }
    files.sort_unstable();
    files
}

#[rustler::nif(schedule = "DirtyIo")]
fn folder_files(env: Env<'_>, folder: String) -> Term<'_> {
    request::guarded(env, || Ok::<_, Atom>(files_below(folder)))
}
