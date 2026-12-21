use std::path::{Path, PathBuf};
use std::time::Instant;

use vortex::array::VortexSessionExecute;
use vortex::array::stream::ArrayStreamExt;
use vortex::file::WriteOptionsSessionExt;
use vortex_nif::engine;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_to_rust_and_back() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test/fixtures/reference.vortex");
    let session = engine::session();
    let started = Instant::now();
    let file = engine::open_path(&session, &path).await.unwrap();
    let result = engine::reference_scan(&file)
        .unwrap()
        .read_all()
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(file.row_count(), 4);
    let mut ctx = session.create_execution_ctx();
    let ids = (0..result.len())
        .map(|index| {
            result
                .execute_scalar(index, &mut ctx)
                .unwrap()
                .as_struct()
                .field_by_idx(0)
                .unwrap()
                .as_primitive()
                .typed_value::<u64>()
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, [2, 4]);
    eprintln!("first scan, including open: {elapsed:?}; IDs: {ids:?}");

    let bytes = engine::to_bytes(session.write_options(), result)
        .await
        .unwrap();
    if let Some(output) = std::env::var_os("VORTEX_REFERENCE_OUTPUT") {
        std::fs::write(PathBuf::from(output), bytes).unwrap();
    }
}
