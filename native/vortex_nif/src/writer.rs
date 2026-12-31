use std::io::{BufWriter, Write};
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rustler::{Atom, Env, LocalPid, Monitor, Resource, ResourceArc, Term};
use tempfile::{NamedTempFile, TempPath};
use vortex::array::VortexSessionExecute;
use vortex::buffer::ByteBuffer;
use vortex::dtype::DType;
use vortex::file::Writer as VortexWriter;
use vortex::io::{IoBuf, VortexWrite};

use crate::hooks::{self, Fault, Stage};
use crate::policy::{self, Policy};
use crate::{Array, atoms, convert, engine, local, local::io_error, order, request, stats};

const WRITE_BUFFER_BYTES: usize = 64 * 1024;

/// Buffered `VortexWrite` over `std::fs::File`.
///
/// Small writes append directly into the 64 KiB `BufWriter` in memory without entering the
/// blocking thread pool; larger writes and flushes run on `spawn_blocking` directly from the
/// caller's `IoBuf`, avoiding `tokio::fs::File`'s per-segment copies and unbuffered syscalls.
struct BufferedFileWrite {
    writer: Option<BufWriter<std::fs::File>>,
}

impl BufferedFileWrite {
    fn new(file: std::fs::File) -> Self {
        Self {
            writer: Some(BufWriter::with_capacity(WRITE_BUFFER_BYTES, file)),
        }
    }
}

impl VortexWrite for BufferedFileWrite {
    async fn write_all<B: IoBuf>(&mut self, buffer: B) -> std::io::Result<B> {
        let slice = buffer.as_slice();
        if slice.is_empty() {
            return Ok(buffer);
        }
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "writer closed"))?;
        if slice.len() <= writer.capacity() - writer.buffer().len() {
            writer.write_all(slice)?;
            return Ok(buffer);
        }
        let mut writer = self
            .writer
            .take()
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "writer closed"))?;
        let (writer, result) = tokio::task::spawn_blocking(move || {
            let result = writer.write_all(buffer.as_slice()).map(|()| buffer);
            (writer, result)
        })
        .await
        .map_err(std::io::Error::other)?;
        self.writer = Some(writer);
        result
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        if self
            .writer
            .as_ref()
            .is_some_and(|writer| writer.buffer().is_empty())
        {
            return Ok(());
        }
        let mut writer = self
            .writer
            .take()
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "writer closed"))?;
        let (writer, result) = tokio::task::spawn_blocking(move || {
            let result = writer.flush();
            (writer, result)
        })
        .await
        .map_err(std::io::Error::other)?;
        self.writer = Some(writer);
        result
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        self.flush().await
    }
}

struct Staging {
    writer: VortexWriter<'static>,
    path: TempPath,
}

#[derive(Clone, Copy)]
struct Summary(u64, u64);

enum State {
    Open(Box<Staging>),
    Working,
    Publishing,
    DurabilityUnknown,
    Aborted,
    Committed(Summary),
}

struct Writer {
    owner: LocalPid,
    dtype: DType,
    destination: PathBuf,
    overwrite: bool,
    sync: bool,
    max_batch_bytes: u64,
    state: Mutex<State>,
    _tracked: stats::Tracked,
}

#[rustler::resource_impl]
impl Resource for Writer {
    const IMPLEMENTS_DOWN: bool = true;

    fn down(&self, _env: Env, _pid: LocalPid, _monitor: Monitor) {
        self.abort();
    }
}

impl Writer {
    fn check_owner(&self, owner: LocalPid) -> Result<(), Atom> {
        if owner == self.owner {
            Ok(())
        } else {
            Err(atoms::not_owner())
        }
    }

    fn abort(&self) {
        if let Ok(mut state) = self.state.lock() {
            if matches!(
                *state,
                State::Committed(_) | State::Publishing | State::DurabilityUnknown
            ) {
                return;
            }
            let previous = mem::replace(&mut *state, State::Aborted);
            drop(state);
            if let State::Open(staging) = previous
                && let Ok(executor) = request::executor()
            {
                let cleanup = stats::PendingCleanup::start();
                executor.runtime.spawn_blocking(move || {
                    drop(staging);
                    drop(cleanup);
                });
            }
        }
    }

    fn begin(&self) -> Result<WriteLease<'_>, Atom> {
        let mut state = self.state.lock().map_err(|_| atoms::internal())?;
        match &*state {
            State::Working | State::Publishing => return Err(atoms::busy()),
            State::Aborted | State::Committed(_) | State::DurabilityUnknown => {
                return Err(atoms::closed());
            }
            State::Open(_) => {}
        }
        let State::Open(staging) = mem::replace(&mut *state, State::Working) else {
            return Err(atoms::internal());
        };
        Ok(WriteLease {
            owner: self,
            staging: Some(staging),
        })
    }

    fn committed(&self) -> Result<Option<Summary>, Atom> {
        Ok(match *self.state.lock().map_err(|_| atoms::internal())? {
            State::Committed(summary) => Some(summary),
            State::DurabilityUnknown => return Err(atoms::commit_unknown()),
            _ => None,
        })
    }
}

struct WriteLease<'a> {
    owner: &'a Writer,
    staging: Option<Box<Staging>>,
}

impl WriteLease<'_> {
    fn complete(&self, next: State) -> Result<(), Atom> {
        let mut state = self.owner.state.lock().map_err(|_| atoms::internal())?;
        if !matches!(*state, State::Working) {
            return Err(atoms::cancelled());
        }
        *state = next;
        Ok(())
    }
}

impl Drop for WriteLease<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.owner.state.lock()
            && matches!(*state, State::Working)
        {
            *state = State::Aborted;
        }
    }
}

#[rustler::nif(schedule = "DirtyIo")]
fn writer_open<'a>(
    env: Env<'a>,
    destination: String,
    dtype: Term<'a>,
    settings: (bool, bool, u64, policy::Settings),
) -> Term<'a> {
    use rustler::Encoder;
    open_writer(env, destination, dtype, settings).encode(env)
}

fn open_writer(
    env: Env,
    destination: String,
    dtype: Term,
    settings: (bool, bool, u64, policy::Settings),
) -> Result<ResourceArc<Writer>, Atom> {
    let (overwrite, sync, max_batch_bytes, policy) = settings;
    let dtype = convert::dtype(dtype)?;
    let destination = PathBuf::from(destination);
    let parent = parent_dir(&destination);
    // Validate the full policy against the schema before creating the staging file.
    let options = Policy::decode(policy)?.options(&dtype)?;
    let executor = request::executor()?;
    let _entered = executor.runtime.enter();
    let temp = staging_builder()
        .prefix(".vortex-")
        .tempfile_in(parent)
        .map_err(|error| io_error(&error))?;
    let (file, path) = NamedTempFile::into_parts(temp);
    let writer = options.spawn_writer(BufferedFileWrite::new(file), dtype.clone());
    let owner = env.pid();
    let writer = ResourceArc::new(Writer {
        _tracked: stats::Tracked::new(stats::Kind::Writer),
        owner,
        dtype,
        destination,
        overwrite,
        sync,
        max_batch_bytes,
        state: Mutex::new(State::Open(Box::new(Staging { writer, path }))),
    });
    writer
        .monitor(Some(env), &owner)
        .ok_or_else(atoms::cancelled)?;
    Ok(writer)
}

#[rustler::nif]
fn writer_append(
    env: Env,
    writer: ResourceArc<Writer>,
    array: ResourceArc<Array>,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    writer.check_owner(owner)?;
    request::submit(env, owner, timeout, async move {
        if array.0.dtype() != &writer.dtype {
            return Err(atoms::schema_mismatch());
        }
        if array.nbytes() > writer.max_batch_bytes {
            return Err(atoms::resource_limit());
        }
        let mut lease = writer.begin()?;
        let mut stage = lease.staging.take().ok_or_else(atoms::internal)?;
        if hooks::fault(Fault::Append) {
            return Err(atoms::io());
        }
        match order::scattered_ranges(&array.0) {
            None => stage.writer.push(array.0.clone()).await,
            Some(ranges) => {
                let session = &request::executor()?.session;
                let mut written = Ok(());
                for range in ranges {
                    let mut ctx = session.create_execution_ctx();
                    let part = order::placed_range(&array.0, range, &mut ctx);
                    drop(ctx);
                    written = stage.writer.push(part.map_err(local::read_error)?).await;
                    if written.is_err() {
                        break;
                    }
                }
                written
            }
        }
        .map_err(|_| atoms::io())?;
        lease.complete(State::Open(stage))?;
        Ok(atoms::ok())
    })
}

#[rustler::nif]
fn writer_finish(
    env: Env,
    writer: ResourceArc<Writer>,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    writer.check_owner(owner)?;
    request::submit(env, owner, timeout, async move {
        if let Some(Summary(rows, bytes)) = writer.committed()? {
            return Ok((rows, bytes));
        }
        let mut lease = writer.begin()?;
        let Staging { writer: sink, path } = *lease.staging.take().ok_or_else(atoms::internal)?;
        if hooks::fault(Fault::Footer) {
            return Err(atoms::io());
        }
        let summary = sink.finish().await.map_err(|_| atoms::io())?;
        if hooks::fault(Fault::Close) {
            return Err(atoms::io());
        }
        let rows = summary.row_count();
        let bytes = summary.size();

        if writer.sync {
            if hooks::fault(Fault::FileSync) {
                return Err(atoms::io());
            }
            let file = tokio::fs::File::open(&path)
                .await
                .map_err(|error| io_error(&error))?;
            file.sync_all().await.map_err(|error| io_error(&error))?;
        }

        // Publication is one blocking filesystem operation. A timed-out caller must reconcile
        // the destination because an already dispatched filesystem operation can finish.
        let destination = writer.destination.clone();
        let overwrite = writer.overwrite;
        let sync = writer.sync;
        let published = writer.clone();
        tokio::task::spawn_blocking(move || {
            {
                let mut state = published.state.lock().map_err(|_| atoms::internal())?;
                if !matches!(*state, State::Working) {
                    return Err(atoms::cancelled());
                }
                *state = State::Publishing;
            }
            hooks::barrier_blocking(Stage::Publication);

            let result = if hooks::fault(Fault::Publish) {
                drop(path);
                Err(atoms::io())
            } else if overwrite {
                keep_mode(&path, &destination);
                path.persist(&destination)
                    .map_err(|error| io_error(&error.error))
            } else {
                path.persist_noclobber(&destination)
                    .map_err(|error| io_error(&error.error))
            };

            let result = result.and_then(|_| {
                if sync && hooks::fault(Fault::DirSync) {
                    return Err(atoms::commit_unknown());
                }
                if sync {
                    std::fs::File::open(parent_dir(&destination))
                        .and_then(|directory| directory.sync_all())
                        .map_err(|_| atoms::commit_unknown())?;
                }
                Ok(())
            });
            let mut state = published
                .state
                .lock()
                .map_err(|_| atoms::commit_unknown())?;
            *state = match result {
                Ok(()) => State::Committed(Summary(rows, bytes)),
                Err(code) if code == atoms::commit_unknown() => State::DurabilityUnknown,
                Err(_) => State::Aborted,
            };
            result?;
            Ok((rows, bytes))
        })
        .await
        .map_err(|_| atoms::commit_unknown())?
    })
}

/// Reports the writer's lifecycle state so a caller can separate confirmed rollback,
/// confirmed publication and an unknown outcome after a timeout or cancellation.
#[rustler::nif]
fn writer_state(writer: ResourceArc<Writer>) -> Result<Atom, Atom> {
    Ok(
        match &*writer.state.lock().map_err(|_| atoms::internal())? {
            State::Open(_) => atoms::open(),
            State::Working => atoms::working(),
            State::Publishing => atoms::publishing(),
            State::DurabilityUnknown => atoms::durability_unknown(),
            State::Aborted => atoms::aborted(),
            State::Committed(_) => atoms::committed(),
        },
    )
}

#[rustler::nif(schedule = "DirtyIo")]
fn writer_abort(env: Env, writer: ResourceArc<Writer>) -> Result<Atom, Atom> {
    writer.check_owner(env.pid())?;
    writer.abort();
    Ok(atoms::ok())
}

struct Bytes(ByteBuffer);

impl rustler::Encoder for Bytes {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        convert::binary(env, self.0.as_slice())
    }
}

#[rustler::nif]
fn array_to_binary(
    env: Env,
    array: ResourceArc<Array>,
    policy: policy::Settings,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let policy = Policy::decode(policy)?;
    request::submit(env, owner, timeout, async move {
        let options = policy.options(array.0.dtype())?;
        if array.nbytes() > convert::MAX_INPUT_BYTES as u64 {
            return Err(atoms::resource_limit());
        }
        let bytes = engine::to_bytes(options, array.0.clone())
            .await
            .map_err(|_| atoms::io())?;
        if bytes.len() > convert::MAX_INPUT_BYTES {
            return Err(atoms::resource_limit());
        }
        Ok(Bytes(bytes))
    })
}

/// Creates staging files with the mode of an ordinary new file (`0666` less the umask) instead
/// of the private default for temporary files, because the file is renamed into place.
pub fn staging_builder<'a>() -> tempfile::Builder<'a, 'a> {
    #[allow(unused_mut)]
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o666));
    }
    builder
}

/// Carries the mode of a replaced regular file over to its replacement. Best effort: a failure
/// leaves the default mode and must not fail the publication.
pub fn keep_mode(staged: &Path, destination: &Path) {
    if let Ok(metadata) = std::fs::metadata(destination)
        && metadata.is_file()
    {
        let _ = std::fs::set_permissions(staged, metadata.permissions());
    }
}

fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}
