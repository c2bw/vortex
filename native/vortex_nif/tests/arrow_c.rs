use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{
    Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StructArray, UInt64Array,
};
use vortex::array::VortexSessionExecute;
use vortex::array::stream::ArrayStreamExt;
use vortex::arrow::ExecuteArrowExt;
use vortex_nif::engine;

struct TrackedReader {
    inner: RecordBatchIterator<Vec<Result<RecordBatch, arrow_schema::ArrowError>>>,
    releases: Arc<AtomicUsize>,
}

impl Drop for TrackedReader {
    fn drop(&mut self) {
        self.releases.fetch_add(1, Ordering::SeqCst);
    }
}

impl Iterator for TrackedReader {
    type Item = Result<RecordBatch, arrow_schema::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

impl RecordBatchReader for TrackedReader {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.inner.schema()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_stream_release_keeps_imported_batch_alive() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test/fixtures/reference.vortex");
    let session = engine::session();
    let file = engine::open_path(&session, &path).await.unwrap();
    let array = engine::reference_scan(&file)
        .unwrap()
        .read_all()
        .await
        .unwrap();
    let mut ctx = session.create_execution_ctx();
    let data = array.execute_arrow(None, &mut ctx).unwrap();
    let batch = RecordBatch::from(data.as_any().downcast_ref::<StructArray>().unwrap());

    let releases = Arc::new(AtomicUsize::new(0));
    let iterator = RecordBatchIterator::new(
        vec![Ok(batch.slice(0, 1)), Ok(batch.slice(1, 1))],
        batch.schema(),
    );
    let stream = FFI_ArrowArrayStream::new(Box::new(TrackedReader {
        inner: iterator,
        releases: releases.clone(),
    }));
    let mut consumer = RecordBatchStreamReader::try_new(stream).unwrap();
    let schema = consumer.schema();
    let first = consumer.next().unwrap().unwrap();
    let retained = consumer.next().unwrap().unwrap();
    assert_eq!(first.num_rows(), 1);
    drop(first);
    drop(consumer);
    assert_eq!(releases.load(Ordering::SeqCst), 1);

    assert_eq!(retained.schema(), schema);
    let ids = retained
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(ids.value(0), 4);
    drop(retained);
    assert_eq!(releases.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------------------
// I3: a hand-written C ABI producer, laid out as the C Stream interface specifies, so the
// consumer sees exactly what a foreign library would hand over. Each callback is counted.
// ---------------------------------------------------------------------------------------

mod foreign {
    use std::ffi::{CString, c_char, c_int, c_void};
    use std::ptr::NonNull;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, to_ffi};
    use arrow_array::{Array, StructArray, UInt64Array};
    use arrow_buffer::{Buffer, ScalarBuffer};
    use arrow_schema::{DataType, Field};

    #[repr(C)]
    pub struct RawStream {
        pub get_schema: Option<unsafe extern "C" fn(*mut RawStream, *mut FFI_ArrowSchema) -> c_int>,
        pub get_next: Option<unsafe extern "C" fn(*mut RawStream, *mut FFI_ArrowArray) -> c_int>,
        pub get_last_error: Option<unsafe extern "C" fn(*mut RawStream) -> *const c_char>,
        pub release: Option<unsafe extern "C" fn(*mut RawStream)>,
        pub private_data: *mut c_void,
    }

    /// What the producer does at each step, and what it has been asked to do.
    #[derive(Default)]
    pub struct Counters {
        pub schema_calls: AtomicUsize,
        pub next_calls: AtomicUsize,
        pub releases: AtomicUsize,
        /// Drops of the tracked value buffers backing exported batches.
        pub buffer_frees: AtomicUsize,
    }

    pub struct Producer {
        pub counters: Arc<Counters>,
        pub fail_schema: bool,
        /// Batches to emit before returning end of stream; `fail_at` errors on that call.
        pub batches: usize,
        pub fail_at: Option<usize>,
        pub error: CString,
    }

    /// A buffer owner that counts its single release.
    struct Tracked {
        values: Vec<u64>,
        counters: Arc<Counters>,
    }

    impl Drop for Tracked {
        fn drop(&mut self) {
            self.counters.buffer_frees.fetch_add(1, Ordering::SeqCst);
        }
    }

    pub fn data_type() -> DataType {
        DataType::Struct(vec![Field::new("id", DataType::UInt64, false)].into())
    }

    /// A struct batch whose only buffer is owned by a counted allocation.
    pub fn tracked_batch(counters: &Arc<Counters>, start: u64, rows: usize) -> StructArray {
        let owner = Arc::new(Tracked {
            values: (start..start + rows as u64).collect(),
            counters: counters.clone(),
        });
        let pointer = NonNull::new(owner.values.as_ptr() as *mut u8).unwrap();
        // SAFETY: the pointer and length describe `owner.values`, which `owner` keeps alive
        // and never mutates for as long as the buffer holds the allocation.
        let buffer = unsafe { Buffer::from_custom_allocation(pointer, rows * 8, owner) };
        let ids = UInt64Array::new(ScalarBuffer::new(buffer, 0, rows), None);
        StructArray::from(vec![(
            Arc::new(Field::new("id", DataType::UInt64, false)),
            Arc::new(ids) as Arc<dyn Array>,
        )])
    }

    unsafe extern "C" fn get_schema(stream: *mut RawStream, out: *mut FFI_ArrowSchema) -> c_int {
        let producer = unsafe { &*((*stream).private_data as *const Producer) };
        producer
            .counters
            .schema_calls
            .fetch_add(1, Ordering::SeqCst);
        if producer.fail_schema {
            return 22; // EINVAL
        }
        let schema = FFI_ArrowSchema::try_from(data_type()).unwrap();
        unsafe { std::ptr::write(out, schema) };
        0
    }

    unsafe extern "C" fn get_next(stream: *mut RawStream, out: *mut FFI_ArrowArray) -> c_int {
        let producer = unsafe { &*((*stream).private_data as *const Producer) };
        let call = producer.counters.next_calls.fetch_add(1, Ordering::SeqCst);
        if producer.fail_at == Some(call) {
            return 5; // EIO
        }
        let array = if call < producer.batches {
            let batch = tracked_batch(&producer.counters, call as u64 * 10, 10);
            to_ffi(&batch.into_data()).unwrap().0
        } else {
            FFI_ArrowArray::empty() // released array: end of stream
        };
        unsafe { std::ptr::write(out, array) };
        0
    }

    unsafe extern "C" fn get_last_error(stream: *mut RawStream) -> *const c_char {
        let producer = unsafe { &*((*stream).private_data as *const Producer) };
        producer.error.as_ptr()
    }

    unsafe extern "C" fn release(stream: *mut RawStream) {
        let stream = unsafe { &mut *stream };
        let producer = unsafe { Box::from_raw(stream.private_data as *mut Producer) };
        producer.counters.releases.fetch_add(1, Ordering::SeqCst);
        // The specification requires release to mark the structure released.
        stream.release = None;
        stream.private_data = std::ptr::null_mut();
    }

    /// Allocates a stream the way a C producer would; the caller hands it to the consumer.
    pub fn stream(producer: Producer) -> Box<RawStream> {
        Box::new(RawStream {
            get_schema: Some(get_schema),
            get_next: Some(get_next),
            get_last_error: Some(get_last_error),
            release: Some(release),
            private_data: Box::into_raw(Box::new(producer)) as *mut c_void,
        })
    }
}

use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi, to_ffi};
use foreign::{Counters, Producer};

fn producer(counters: &Arc<foreign::Counters>) -> Producer {
    Producer {
        counters: counters.clone(),
        fail_schema: false,
        batches: 3,
        fail_at: None,
        error: std::ffi::CString::new("producer: disk went away").unwrap(),
    }
}

/// Moves a raw producer stream into the consumer, as a C caller passing a pointer would.
/// The box stands for the producer's own heap allocation of the structure.
#[allow(clippy::boxed_local)]
fn consume(
    mut raw: Box<foreign::RawStream>,
) -> Result<RecordBatchStreamReader, arrow_schema::ArrowError> {
    // SAFETY: `RawStream` has the C Stream layout; `from_raw` moves the callbacks out and
    // leaves `raw` released, so dropping the box afterwards frees only the shell.
    let stream = unsafe {
        FFI_ArrowArrayStream::from_raw(
            &mut *raw as *mut foreign::RawStream as *mut FFI_ArrowArrayStream,
        )
    };
    assert!(
        raw.release.is_none(),
        "ownership moved out of the producer's structure"
    );
    RecordBatchStreamReader::try_new(stream)
}

#[test]
fn i3_initialization_failure_reports_producer_error_and_releases_once() {
    let counters = Arc::new(Counters::default());
    let raw = foreign::stream(Producer {
        fail_schema: true,
        ..producer(&counters)
    });
    let Err(error) = consume(raw) else {
        panic!("get_schema failure is an error")
    };
    let error = error.to_string();
    assert!(error.contains("Error code: 22"), "{error}");
    assert!(error.contains("producer: disk went away"), "{error}");
    assert_eq!(counters.schema_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counters.next_calls.load(Ordering::SeqCst), 0);
    assert_eq!(counters.releases.load(Ordering::SeqCst), 1);
}

#[test]
fn i3_early_release_stops_pulling_and_retained_batch_outlives_stream() {
    let counters = Arc::new(Counters::default());
    let mut reader = consume(foreign::stream(producer(&counters))).unwrap();
    let schema = reader.schema();
    let retained = reader.next().unwrap().unwrap();
    drop(reader); // consumer stops after the first of three batches

    assert_eq!(counters.next_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counters.releases.load(Ordering::SeqCst), 1);
    // The batch's buffer belongs to the imported array, not to the stream.
    assert_eq!(counters.buffer_frees.load(Ordering::SeqCst), 0);
    assert_eq!(retained.schema(), schema);
    let ids = retained
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(ids.values().to_vec(), (0..10).collect::<Vec<u64>>());

    drop(retained);
    assert_eq!(counters.buffer_frees.load(Ordering::SeqCst), 1);
    assert_eq!(counters.releases.load(Ordering::SeqCst), 1);
}

#[test]
fn i3_producer_failure_mid_stream_cancels_and_releases_everything_once() {
    let counters = Arc::new(Counters::default());
    let raw = foreign::stream(Producer {
        fail_at: Some(1),
        ..producer(&counters)
    });
    let mut reader = consume(raw).unwrap();
    let first = reader.next().unwrap().unwrap();
    let error = reader.next().unwrap().err().unwrap().to_string();
    assert!(
        error.contains("Error code: 5") && error.contains("disk went away"),
        "{error}"
    );
    drop(reader);
    drop(first);

    assert_eq!(counters.next_calls.load(Ordering::SeqCst), 2);
    assert_eq!(counters.releases.load(Ordering::SeqCst), 1);
    assert_eq!(counters.buffer_frees.load(Ordering::SeqCst), 1);
}

#[test]
fn i3_full_stream_releases_each_batch_and_the_stream_exactly_once() {
    let counters = Arc::new(Counters::default());
    let reader = consume(foreign::stream(producer(&counters))).unwrap();
    let total: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
    assert_eq!(total, 30);
    // Three batches and the end-of-stream call; the reader was consumed and dropped.
    assert_eq!(counters.next_calls.load(Ordering::SeqCst), 4);
    assert_eq!(counters.releases.load(Ordering::SeqCst), 1);
    assert_eq!(counters.buffer_frees.load(Ordering::SeqCst), 3);
}

#[test]
fn i3_c_data_import_failure_still_releases_exported_buffers_once() {
    let counters = Arc::new(Counters::default());
    let data = foreign::tracked_batch(&counters, 0, 4).into_data();
    let (array, _) = to_ffi(&data).unwrap();
    drop(data);
    assert_eq!(
        counters.buffer_frees.load(Ordering::SeqCst),
        0,
        "the C array owns the buffer"
    );

    // A schema whose format string no consumer understands.
    let schema = FFI_ArrowSchema::try_new("~not-a-format", vec![], None).unwrap();
    // SAFETY: `array` is a valid exported array; the schema is valid but describes an
    // unknown type, so import must fail before reading any buffer.
    let error = unsafe { from_ffi(array, &schema) }.unwrap_err().to_string();
    assert!(
        error.contains("not-a-format") || error.contains("format"),
        "{error}"
    );
    assert_eq!(counters.buffer_frees.load(Ordering::SeqCst), 1);
}

#[test]
fn i3_c_data_schema_retained_after_array_release() {
    let counters = Arc::new(Counters::default());
    let data = foreign::tracked_batch(&counters, 5, 2).into_data();
    let (array, schema) = to_ffi(&data).unwrap();
    drop(data);
    // SAFETY: both structures come from `to_ffi` and are consumed once.
    let imported = unsafe { from_ffi(array, &schema) }.unwrap();
    drop(imported);
    assert_eq!(counters.buffer_frees.load(Ordering::SeqCst), 1);
    // The schema has its own release; it stays usable after the array is gone.
    let field = arrow_schema::Field::try_from(&schema).unwrap();
    assert_eq!(field.data_type(), &foreign::data_type());
    drop(schema);

    // An array released without import frees its buffer once as well.
    let unused = FFI_ArrowArray::new(&foreign::tracked_batch(&counters, 0, 1).into_data());
    assert_eq!(counters.buffer_frees.load(Ordering::SeqCst), 1);
    drop(unused);
    assert_eq!(counters.buffer_frees.load(Ordering::SeqCst), 2);
}
