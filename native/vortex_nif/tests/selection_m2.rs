//! M2.3 regression contract for sparse selection and columnar logical-size validation.
//!
//! Verifies byte-for-byte agreement between the columnar fast paths (`check_logical_weights`)
//! and the independent scalar oracle (`check_logical_scalar`) across every supported dtype
//! and encoding, checks exact `-1 / 0 / +1` byte boundaries, duplicate-expansion bombs,
//! overflow handling, zero scalar probes on supported fast paths, and cancellation checkpoints.

use std::sync::atomic::AtomicBool;

use vortex::array::arrays::{
    ChunkedArray, ConstantArray, DictArray, ExtensionArray, FixedSizeListArray, ListArray,
    ListViewArray, MaskedArray, PrimitiveArray, StructArray, VarBinArray, VarBinViewArray,
};
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex::buffer::Buffer;
use vortex::compressor::BtrBlocksCompressor;
use vortex::dtype::{DType, FieldNames, Nullability};
use vortex::encodings::fsst::{FSST, fsst_compress, fsst_train_compressor};
use vortex::scalar::Scalar;
use vortex_nif::compact::compact;
use vortex_nif::engine::{self, EngineError};
use vortex_nif::selection::{Selection, Weights, check_logical_scalar, check_logical_weights};

fn assert_matches_oracle(
    label: &str,
    session: &vortex::session::VortexSession,
    array: &ArrayRef,
    weights: Weights<'_>,
    expect_zero_scalar_probes: bool,
) {
    let oracle = check_logical_scalar(session, array, weights, u64::MAX, None)
        .unwrap_or_else(|e| panic!("{label}: oracle failed: {e:?}"));
    let fast = check_logical_weights(session, array, weights, u64::MAX, None)
        .unwrap_or_else(|e| panic!("{label}: fast path failed: {e:?}"));

    assert_eq!(
        fast.logical_bytes, oracle.logical_bytes,
        "{label}: logical bytes mismatch (fast={} vs oracle={})",
        fast.logical_bytes, oracle.logical_bytes
    );

    if expect_zero_scalar_probes {
        assert_eq!(
            fast.scalar_probes, 0,
            "{label}: expected 0 scalar probes on fast path, got {}",
            fast.scalar_probes
        );
    }

    let required = oracle.logical_bytes;
    // Exact boundary: required -> Ok, required + 1 -> Ok, required - 1 (when > 0) -> ResourceLimit
    check_logical_weights(session, array, weights, required, None)
        .unwrap_or_else(|e| panic!("{label}: exact boundary {required} rejected: {e:?}"));
    if required < u64::MAX {
        check_logical_weights(session, array, weights, required + 1, None)
            .unwrap_or_else(|e| panic!("{label}: boundary+1 rejected: {e:?}"));
    }
    if required > 0 {
        let err = check_logical_weights(session, array, weights, required - 1, None).expect_err(
            &format!("{label}: boundary-1 ({}) should fail", required - 1),
        );
        assert!(
            matches!(err, EngineError::ResourceLimit),
            "{label}: expected ResourceLimit, got {err:?}"
        );
    }
}

#[test]
fn m2_columnar_matches_oracle_across_dtypes_and_encodings() {
    let session = engine::session();
    let mut ctx = session.create_execution_ctx();

    // 1. VarBinView with empty strings, multi-byte UTF-8, and nulls
    let vbv = VarBinViewArray::from_iter_nullable_str([
        Some(""),
        Some("hello"),
        None,
        Some("日本語🚀"),
        Some("a-longer-string-exceeding-12-bytes-inline-view"),
        None,
    ])
    .into_array();
    let w6 = [1u64, 3, 5, 2, 4, 7];
    assert_matches_oracle("varbinview_unit", &session, &vbv, Weights::Unit(6), true);
    assert_matches_oracle(
        "varbinview_weighted",
        &session,
        &vbv,
        Weights::Weighted(&w6),
        true,
    );

    // 2. Sliced VarBinView (preserves local offset base)
    let vbv_sliced = vbv.slice(1..5).unwrap();
    let w4 = [2u64, 1, 3, 2];
    assert_matches_oracle(
        "varbinview_sliced_unit",
        &session,
        &vbv_sliced,
        Weights::Unit(4),
        true,
    );
    assert_matches_oracle(
        "varbinview_sliced_weighted",
        &session,
        &vbv_sliced,
        Weights::Weighted(&w4),
        true,
    );

    // 3. VarBin (non-nullable & nullable)
    let vb_nonnull = VarBinArray::from_vec(
        vec!["", "abc", "defgh", "ijklmnop"],
        DType::Utf8(Nullability::NonNullable),
    )
    .into_array();
    assert_matches_oracle(
        "varbin_nonnull_unit",
        &session,
        &vb_nonnull,
        Weights::Unit(4),
        true,
    );
    assert_matches_oracle(
        "varbin_nonnull_weighted",
        &session,
        &vb_nonnull,
        Weights::Weighted(&w4),
        true,
    );
    let vb_null = VarBinArray::from_iter(
        [Some("xy"), None, Some(""), Some("zzzzz")],
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();
    assert_matches_oracle(
        "varbin_null_unit",
        &session,
        &vb_null,
        Weights::Unit(4),
        true,
    );
    assert_matches_oracle(
        "varbin_null_weighted",
        &session,
        &vb_null,
        Weights::Weighted(&w4),
        true,
    );

    // 4. FSST-compressed high-cardinality UTF-8 strings (zero decompression & zero scalar probes!)
    let high_card: Vec<Option<String>> = (0..500)
        .map(|i| {
            if i % 11 == 0 {
                None
            } else {
                Some(format!(
                    "service-prod-us-east-1-node-{i:04}-payload-{}",
                    "x".repeat(i % 40)
                ))
            }
        })
        .collect();
    let vb_hc = VarBinArray::from_iter(
        high_card.iter().map(|s| s.as_deref()),
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();
    let compressor = fsst_train_compressor(&vb_hc, &mut ctx).unwrap();
    let fsst = fsst_compress(&vb_hc, &compressor, &mut ctx)
        .unwrap()
        .into_array();
    assert!(fsst.is::<FSST>(), "expected FSST encoding");
    let w_hc: Vec<u64> = (0..500).map(|i| (i % 5) as u64).collect();
    assert_matches_oracle("fsst_unit", &session, &fsst, Weights::Unit(500), true);
    assert_matches_oracle(
        "fsst_weighted",
        &session,
        &fsst,
        Weights::Weighted(&w_hc),
        true,
    );

    // 5. DictArray over VarBinView with nullable codes
    let dict_vals =
        VarBinViewArray::from_iter_str(["alpha", "beta-longer-string", ""]).into_array();
    let dict_codes =
        PrimitiveArray::from_option_iter([Some(0u16), None, Some(1), Some(2), Some(1), Some(0)])
            .into_array();
    let dict = DictArray::try_new(dict_codes, dict_vals)
        .unwrap()
        .into_array();
    assert_matches_oracle("dict_unit", &session, &dict, Weights::Unit(6), true);
    assert_matches_oracle(
        "dict_weighted",
        &session,
        &dict,
        Weights::Weighted(&w6),
        true,
    );

    // 6. ConstantArray (variable-width string and null)
    let const_str = ConstantArray::new(Scalar::from("constant-value-123"), 50).into_array();
    let w50: Vec<u64> = (0..50).map(|i| (i % 3 + 1) as u64).collect();
    assert_matches_oracle(
        "const_str_unit",
        &session,
        &const_str,
        Weights::Unit(50),
        true,
    );
    assert_matches_oracle(
        "const_str_weighted",
        &session,
        &const_str,
        Weights::Weighted(&w50),
        true,
    );

    // 7. ListArray (fixed-width elements AND variable-width elements)
    let list_elems_i32 = PrimitiveArray::new(
        Buffer::from_iter([10i32, 20, 30, 40, 50]),
        Validity::NonNullable,
    )
    .into_array();
    let list_offsets =
        PrimitiveArray::new(Buffer::from_iter([0u32, 2, 2, 5, 5]), Validity::NonNullable)
            .into_array();
    let list_fixed = ListArray::try_new(
        list_elems_i32,
        list_offsets.clone(),
        Validity::from_iter([true, true, true, false]),
        &mut ctx,
    )
    .unwrap()
    .into_array();
    assert_matches_oracle(
        "list_fixed_unit",
        &session,
        &list_fixed,
        Weights::Unit(4),
        true,
    );
    assert_matches_oracle(
        "list_fixed_weighted",
        &session,
        &list_fixed,
        Weights::Weighted(&w4),
        true,
    );

    let list_elems_str = VarBinViewArray::from_iter_nullable_str([
        Some("one"),
        None,
        Some("three"),
        Some("four-long"),
        Some(""),
    ])
    .into_array();
    let list_var = ListArray::try_new(
        list_elems_str.clone(),
        list_offsets,
        Validity::from_iter([true, true, true, false]),
        &mut ctx,
    )
    .unwrap()
    .into_array();
    assert_matches_oracle("list_var_unit", &session, &list_var, Weights::Unit(4), true);
    assert_matches_oracle(
        "list_var_weighted",
        &session,
        &list_var,
        Weights::Weighted(&w4),
        true,
    );

    // 8. ListViewArray (overlapping/out-of-order spans + variable elements)
    let lv_offsets =
        PrimitiveArray::new(Buffer::from_iter([2u32, 0, 1, 0]), Validity::NonNullable).into_array();
    let lv_sizes =
        PrimitiveArray::new(Buffer::from_iter([3u32, 2, 0, 4]), Validity::NonNullable).into_array();
    let listview_var = ListViewArray::try_new(
        list_elems_str,
        lv_offsets,
        lv_sizes,
        Validity::from_iter([true, true, true, false]),
        &mut ctx,
    )
    .unwrap()
    .into_array();
    assert_matches_oracle(
        "listview_var_unit",
        &session,
        &listview_var,
        Weights::Unit(4),
        true,
    );
    assert_matches_oracle(
        "listview_var_weighted",
        &session,
        &listview_var,
        Weights::Weighted(&w4),
        true,
    );

    // 9. FixedSizeList (both fixed and variable child)
    let fsl_elems =
        VarBinViewArray::from_iter_str(["a", "bb", "ccc", "dddd", "e", "ff", "ggg", "hhhh"])
            .into_array();
    let fsl_var = FixedSizeListArray::try_new(
        fsl_elems,
        2,
        Validity::from_iter([true, false, true, true]),
        4,
    )
    .unwrap()
    .into_array();
    assert_matches_oracle("fsl_var_unit", &session, &fsl_var, Weights::Unit(4), true);
    assert_matches_oracle(
        "fsl_var_weighted",
        &session,
        &fsl_var,
        Weights::Weighted(&w4),
        true,
    );

    // 10. Nullable Struct mixing fixed + variable children (propagates parent nulls!)
    let id_col =
        PrimitiveArray::new(Buffer::from_iter([1u64, 2, 3, 4]), Validity::NonNullable).into_array();
    let nullable_struct = StructArray::try_new(
        FieldNames::from(["id", "text", "items"]),
        vec![id_col.clone(), vb_null.clone(), list_var.clone()],
        4,
        Validity::from_iter([true, false, true, true]),
    )
    .unwrap()
    .into_array();
    assert_matches_oracle(
        "nullable_struct_unit",
        &session,
        &nullable_struct,
        Weights::Unit(4),
        true,
    );
    assert_matches_oracle(
        "nullable_struct_weighted",
        &session,
        &nullable_struct,
        Weights::Weighted(&w4),
        true,
    );

    // 11. MaskedArray
    let masked = MaskedArray::try_new(
        vb_nonnull.clone(),
        Validity::from_iter([true, false, true, false]),
        &mut ctx,
    )
    .unwrap()
    .into_array();
    assert_matches_oracle("masked_unit", &session, &masked, Weights::Unit(4), true);
    assert_matches_oracle(
        "masked_weighted",
        &session,
        &masked,
        Weights::Weighted(&w4),
        true,
    );

    // 12. ChunkedArray with mixed compressed chunks (BtrBlocks-compressed struct chunks)
    let c1 = BtrBlocksCompressor::from_session(&session)
        .compress(&nullable_struct, &mut ctx)
        .unwrap();
    let c2 = nullable_struct.slice(1..4).unwrap();
    let chunked = ChunkedArray::try_new(vec![c1, c2], nullable_struct.dtype().clone())
        .unwrap()
        .into_array();
    let w7 = [2u64, 0, 3, 1, 4, 2, 1];
    assert_matches_oracle(
        "chunked_mixed_unit",
        &session,
        &chunked,
        Weights::Unit(7),
        true,
    );
    assert_matches_oracle(
        "chunked_mixed_weighted",
        &session,
        &chunked,
        Weights::Weighted(&w7),
        true,
    );

    // 13. ExtensionArray (Date over i32 storage)
    let date_ext = vortex::temporal::datetime::Date::try_new(
        vortex::temporal::datetime::TimeUnit::Days,
        Nullability::NonNullable,
    )
    .unwrap()
    .erased();
    let days =
        PrimitiveArray::new(Buffer::from_iter([1i32, 2, 3, 4]), Validity::NonNullable).into_array();
    let ext = ExtensionArray::try_new(date_ext, days)
        .unwrap()
        .into_array();
    assert_matches_oracle(
        "extension_fixed_unit",
        &session,
        &ext,
        Weights::Unit(4),
        true,
    );
    assert_matches_oracle(
        "extension_fixed_weighted",
        &session,
        &ext,
        Weights::Weighted(&w4),
        true,
    );

    // 14. Empty array
    let empty = VarBinViewArray::from_iter_str(std::iter::empty::<&str>()).into_array();
    assert_matches_oracle("empty", &session, &empty, Weights::Unit(0), true);
}

#[test]
fn m2_duplicate_bomb_overflow_and_cancellation() {
    let session = engine::session();
    let big = "x".repeat(32 * 1024);
    let arr = VarBinViewArray::from_iter_str([big.as_str(), "tiny"]).into_array();

    // Repeat 32 KiB string 4,096 times = 128 MiB logical; must fail under 1 MiB cap BEFORE expansion.
    let indices = vec![0u64; 4096];
    let err = engine::array_take(&session, &arr, indices.clone(), (10_000, 1024 * 1024))
        .expect_err("expected resource_limit on 128 MiB bomb");
    assert!(matches!(err, EngineError::ResourceLimit));

    // Adequate budget (256 MiB) succeeds and preserves length/values.
    let ok = engine::array_take(&session, &arr, indices, (10_000, 256 * 1024 * 1024)).unwrap();
    assert_eq!(ok.len(), 4096);

    // Overflow check without allocating extreme buffers.
    let huge_weights = [u64::MAX, u64::MAX];
    let err = check_logical_weights(
        &session,
        &arr,
        Weights::Weighted(&huge_weights),
        u64::MAX,
        None,
    )
    .expect_err("expected overflow -> ResourceLimit");
    assert!(matches!(err, EngineError::ResourceLimit));

    // Sorted-unique identity detection avoids inverse allocation & sort.
    let sel_id = Selection::new(vec![0, 5, 10, 99], 100, (1000, 1024 * 1024)).unwrap();
    assert!(sel_id.is_identity());
    let sel_shuf = Selection::new(vec![10, 0, 10, 5], 100, (1000, 1024 * 1024)).unwrap();
    assert!(!sel_shuf.is_identity());
    assert_eq!(&*sel_shuf.sorted, &[0, 5, 10]);

    // Cancellation checkpoint during validation.
    let flag = AtomicBool::new(true);
    let err = check_logical_scalar(&session, &arr, Weights::Unit(2), u64::MAX, Some(&flag))
        .expect_err("expected Cancelled");
    assert!(matches!(err, EngineError::Cancelled));
}

#[test]
fn unsorted_positions_normalize_alike_for_any_file_length() {
    let requested = vec![7, 3, 7, 0, 1_000_000, 3, 9];
    // The longest file leaves no room to pack a position beside its row.
    for row_count in [1_000_001, 1 << 61, u64::MAX] {
        let selection = Selection::new(requested.clone(), row_count, (100, 1 << 20)).unwrap();
        assert_eq!(selection.sorted.as_slice(), &[0, 3, 7, 9, 1_000_000]);
        let weights: Vec<u64> = (0..5).map(|row| selection.weights().weight(row)).collect();
        assert_eq!(weights, [1, 2, 2, 1, 1]);
        let session = engine::session();
        let unique = selection.sorted_array();
        let restored = selection.restore(&session, unique, 1 << 20).unwrap();
        let values = restored
            .execute::<PrimitiveArray>(&mut session.create_execution_ctx())
            .unwrap();
        assert_eq!(values.as_slice::<u64>(), requested.as_slice());
    }
}

#[test]
fn compacting_repeated_strings_keeps_one_copy_of_each_payload() {
    let session = engine::session();
    let mut ctx = session.create_execution_ctx();
    let values = VarBinViewArray::from_iter_nullable_str([
        Some("a payload that is too long to be inlined"),
        None,
        Some("short"),
        Some("another payload that is not inlined either"),
    ])
    .into_array();
    let codes: Vec<u64> = (0..4_000).map(|row| row % 4).collect();
    let codes = PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array();
    let rows = values.take(codes).unwrap();
    let compacted = compact(rows.clone(), &mut ctx).unwrap();
    // 16 bytes per view, a validity bit and the two payloads.
    assert!(compacted.nbytes() < 65_000, "{} bytes", compacted.nbytes());
    for row in 0..8 {
        assert_eq!(
            compacted.execute_scalar(row, &mut ctx).unwrap(),
            rows.execute_scalar(row, &mut ctx).unwrap()
        );
    }

    // A few rows of a large buffer are written out instead.
    let long: Vec<String> = (0..4_000)
        .map(|row| format!("payload number {row:>20}"))
        .collect();
    let sliced = VarBinViewArray::from_iter_str(&long)
        .into_array()
        .slice(10..12)
        .unwrap();
    let compacted = compact(sliced, &mut ctx).unwrap();
    assert!(compacted.nbytes() < 200, "{} bytes", compacted.nbytes());
}
