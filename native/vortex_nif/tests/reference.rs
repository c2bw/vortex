use std::path::{Path, PathBuf};
use std::time::Instant;

use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::array::stream::ArrayStreamExt;
use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;
use vortex_nif::engine;

/// Files of the released Elixir versions, read with the crate alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn elixir_to_rust() {
    let releases = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test/fixtures/release");
    let session = VortexSession::default().with_tokio();
    let mut read = 0;
    for release in std::fs::read_dir(releases).unwrap() {
        for compression in ["none", "default", "compact"] {
            let path = release
                .as_ref()
                .unwrap()
                .path()
                .join(format!("numbers-{compression}.vortex"));
            let file = session.open_options().open_path(&path).await.unwrap();
            let rows = file
                .scan()
                .unwrap()
                .into_array_stream()
                .unwrap()
                .read_all()
                .await
                .unwrap();
            assert_eq!(rows.len(), 300);
            let mut ctx = session.create_execution_ctx();
            for (field, row, value) in [(0, 0, 1), (0, 299, 300), (1, 250, 51)] {
                let row = rows.execute_scalar(row, &mut ctx).unwrap();
                let cell = row.as_struct().field_by_idx(field).unwrap();
                let cell = cell.as_primitive();
                let found = match field {
                    0 => cell.typed_value::<i64>().unwrap(),
                    _ => i64::from(cell.typed_value::<u8>().unwrap()),
                };
                assert_eq!(found, value, "{}", path.display());
            }
            read += 1;
        }
    }
    assert!(read >= 9);
}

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
