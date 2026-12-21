//! Seeded Rust property tests with shrinking for K1.
//!
//! Run with `cargo test --offline --locked --test properties`.
//! Override the seed with `VORTEX_PROP_SEED=<u64>` and iterations with `VORTEX_PROP_CASES=<usize>`.

use futures::StreamExt;
use vortex::array::arrays::{
    BoolArray, ChunkedArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex::array::stream::ArrayStreamExt;
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex::buffer::Buffer;
use vortex::compressor::BtrBlocksCompressor;
use vortex::dtype::{DType, FieldNames, Nullability, PType};
use vortex::expr::{
    Expression, and, col, eq, gt, gt_eq, is_null, lit, lt, lt_eq, not, not_eq, or, root, select,
};
use vortex::file::WriteOptionsSessionExt;
use vortex::session::VortexSession;
use vortex_nif::engine;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15)
    }

    fn next_u64(&mut self) -> u64 {
        let mut z = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        self.0 = z;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper: usize) -> usize {
        if upper == 0 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }

    fn bool(&mut self, true_pct: usize) -> bool {
        self.range(100) < true_pct
    }

    fn i32_in(&mut self, lo: i32, hi: i32) -> i32 {
        let span = (hi as i64 - lo as i64 + 1) as u64;
        (lo as i64 + (self.next_u64() % span) as i64) as i32
    }

    fn opt_i32(&mut self) -> Option<i32> {
        if self.bool(20) {
            None
        } else {
            Some(match self.range(6) {
                0 => 0,
                1 => i32::MIN,
                2 => i32::MAX,
                _ => self.i32_in(-25, 25),
            })
        }
    }

    fn opt_string(&mut self) -> Option<String> {
        if self.bool(20) {
            None
        } else {
            let len = self.range(12);
            let alphabet = b"abcXYZ012_-";
            let s: String = (0..len)
                .map(|_| alphabet[self.range(alphabet.len())] as char)
                .collect();
            Some(s)
        }
    }

    fn opt_bool(&mut self) -> Option<bool> {
        match self.range(3) {
            0 => None,
            1 => Some(false),
            _ => Some(true),
        }
    }
}

fn seed_from_env() -> u64 {
    std::env::var("VORTEX_PROP_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x2026_1220_0001)
}

fn cases_from_env() -> usize {
    std::env::var("VORTEX_PROP_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(40)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Row {
    id: u64,
    a: Option<i32>,
    b: Option<i32>,
    s: Option<String>,
    flag: Option<bool>,
}

#[derive(Clone, Debug)]
enum Pred {
    Eq(&'static str, i32),
    Neq(&'static str, i32),
    Gt(&'static str, i32),
    Gte(&'static str, i32),
    Lt(&'static str, i32),
    Lte(&'static str, i32),
    IsNull(&'static str),
    FlagTrue,
    Not(Box<Pred>),
    And(Box<Pred>, Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
}

impl Pred {
    fn generate(rng: &mut Rng, depth: usize) -> Self {
        let leaf = |rng: &mut Rng| {
            let col_name = if rng.bool(50) { "a" } else { "b" };
            let v = rng.i32_in(-25, 25);
            match rng.range(8) {
                0 => Pred::Eq(col_name, v),
                1 => Pred::Neq(col_name, v),
                2 => Pred::Gt(col_name, v),
                3 => Pred::Gte(col_name, v),
                4 => Pred::Lt(col_name, v),
                5 => Pred::Lte(col_name, v),
                6 => Pred::IsNull(if rng.bool(50) { col_name } else { "s" }),
                _ => Pred::FlagTrue,
            }
        };
        if depth == 0 || rng.bool(45) {
            leaf(rng)
        } else {
            match rng.range(3) {
                0 => Pred::Not(Box::new(Self::generate(rng, depth - 1))),
                1 => Pred::And(
                    Box::new(Self::generate(rng, depth - 1)),
                    Box::new(Self::generate(rng, depth - 1)),
                ),
                _ => Pred::Or(
                    Box::new(Self::generate(rng, depth - 1)),
                    Box::new(Self::generate(rng, depth - 1)),
                ),
            }
        }
    }

    fn to_vortex(&self) -> Expression {
        match self {
            Pred::Eq(c, v) => eq(col(*c), lit(*v)),
            Pred::Neq(c, v) => not_eq(col(*c), lit(*v)),
            Pred::Gt(c, v) => gt(col(*c), lit(*v)),
            Pred::Gte(c, v) => gt_eq(col(*c), lit(*v)),
            Pred::Lt(c, v) => lt(col(*c), lit(*v)),
            Pred::Lte(c, v) => lt_eq(col(*c), lit(*v)),
            Pred::IsNull(c) => is_null(col(*c)),
            Pred::FlagTrue => eq(col("flag"), lit(true)),
            Pred::Not(inner) => not(inner.to_vortex()),
            Pred::And(l, r) => and(l.to_vortex(), r.to_vortex()),
            Pred::Or(l, r) => or(l.to_vortex(), r.to_vortex()),
        }
    }

    /// Independent 3-valued Kleene evaluator.
    fn eval(&self, row: &Row) -> Option<bool> {
        let field = |name: &str| match name {
            "a" => row.a,
            "b" => row.b,
            _ => None,
        };
        match self {
            Pred::Eq(c, v) => field(c).map(|x| x == *v),
            Pred::Neq(c, v) => field(c).map(|x| x != *v),
            Pred::Gt(c, v) => field(c).map(|x| x > *v),
            Pred::Gte(c, v) => field(c).map(|x| x >= *v),
            Pred::Lt(c, v) => field(c).map(|x| x < *v),
            Pred::Lte(c, v) => field(c).map(|x| x <= *v),
            Pred::IsNull("a") => Some(row.a.is_none()),
            Pred::IsNull("b") => Some(row.b.is_none()),
            Pred::IsNull("s") => Some(row.s.is_none()),
            Pred::IsNull(_) => Some(false),
            Pred::FlagTrue => row.flag,
            Pred::Not(inner) => inner.eval(row).map(|b| !b),
            Pred::And(l, r) => match (l.eval(row), r.eval(row)) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
            Pred::Or(l, r) => match (l.eval(row), r.eval(row)) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
        }
    }

    fn shrinks(&self) -> Vec<Pred> {
        match self {
            Pred::Not(inner) => {
                let mut out = vec![(**inner).clone()];
                out.extend(inner.shrinks().into_iter().map(|s| Pred::Not(Box::new(s))));
                out
            }
            Pred::And(l, r) => {
                let mut out = vec![(**l).clone(), (**r).clone()];
                out.extend(
                    l.shrinks()
                        .into_iter()
                        .map(|s| Pred::And(Box::new(s), r.clone())),
                );
                out.extend(
                    r.shrinks()
                        .into_iter()
                        .map(|s| Pred::And(l.clone(), Box::new(s))),
                );
                out
            }
            Pred::Or(l, r) => {
                let mut out = vec![(**l).clone(), (**r).clone()];
                out.extend(
                    l.shrinks()
                        .into_iter()
                        .map(|s| Pred::Or(Box::new(s), r.clone())),
                );
                out.extend(
                    r.shrinks()
                        .into_iter()
                        .map(|s| Pred::Or(l.clone(), Box::new(s))),
                );
                out
            }
            _ => Vec::new(),
        }
    }
}

fn shrink_vec<T: Clone>(items: &[T], fails: impl Fn(&[T]) -> bool) -> Vec<T> {
    let mut best = items.to_vec();
    let mut improved = true;
    while improved && !best.is_empty() {
        improved = false;
        // Try halves first for logarithmic shrinking.
        if best.len() > 1 {
            let mid = best.len() / 2;
            let next = if fails(&best[..mid]) {
                Some(best[..mid].to_vec())
            } else if fails(&best[mid..]) {
                Some(best[mid..].to_vec())
            } else {
                None
            };
            if let Some(smaller) = next {
                best = smaller;
                improved = true;
                continue;
            }
        }
        // Then try dropping individual elements.
        for i in 0..best.len() {
            let mut candidate = Vec::with_capacity(best.len() - 1);
            candidate.extend_from_slice(&best[..i]);
            candidate.extend_from_slice(&best[i + 1..]);
            if fails(&candidate) {
                best = candidate;
                improved = true;
                break;
            }
        }
    }
    best
}

fn shrink_pred(pred: &Pred, fails: impl Fn(&Pred) -> bool) -> Pred {
    let mut best = pred.clone();
    loop {
        if let Some(smaller) = best.shrinks().into_iter().find(&fails) {
            best = smaller;
        } else {
            return best;
        }
    }
}

fn gen_rows(rng: &mut Rng, max_len: usize) -> Vec<Row> {
    let len = rng.range(max_len + 1);
    (0..len)
        .map(|i| Row {
            id: i as u64,
            a: rng.opt_i32(),
            b: rng.opt_i32(),
            s: rng.opt_string(),
            flag: rng.opt_bool(),
        })
        .collect()
}

fn table_dtype() -> DType {
    DType::Struct(
        vortex::dtype::StructFields::new(
            FieldNames::from(["id", "a", "b", "s", "flag"]),
            vec![
                DType::Primitive(PType::U64, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::Nullable),
                DType::Primitive(PType::I32, Nullability::Nullable),
                DType::Utf8(Nullability::Nullable),
                DType::Bool(Nullability::Nullable),
            ],
        ),
        Nullability::NonNullable,
    )
}

fn rows_to_array(rows: &[Row]) -> ArrayRef {
    let ids = PrimitiveArray::new(
        Buffer::from_iter(rows.iter().map(|r| r.id)),
        Validity::NonNullable,
    )
    .into_array();
    let a = PrimitiveArray::from_option_iter(rows.iter().map(|r| r.a)).into_array();
    let b = PrimitiveArray::from_option_iter(rows.iter().map(|r| r.b)).into_array();
    let s =
        VarBinViewArray::from_iter_nullable_str(rows.iter().map(|r| r.s.as_deref())).into_array();
    let flag = BoolArray::from_iter(rows.iter().map(|r| r.flag)).into_array();
    StructArray::try_new(
        FieldNames::from(["id", "a", "b", "s", "flag"]),
        vec![ids, a, b, s, flag],
        rows.len(),
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn rows_to_chunked(rows: &[Row], chunk_size: usize) -> ArrayRef {
    if rows.is_empty() {
        return rows_to_array(rows);
    }
    let chunks: Vec<ArrayRef> = rows.chunks(chunk_size.max(1)).map(rows_to_array).collect();
    if chunks.len() == 1 {
        chunks.into_iter().next().unwrap()
    } else {
        ChunkedArray::try_new(chunks, table_dtype())
            .unwrap()
            .into_array()
    }
}

fn array_to_rows(session: &VortexSession, array: &ArrayRef) -> Vec<Row> {
    let mut ctx = session.create_execution_ctx();
    (0..array.len())
        .map(|i| {
            let scalar = array.execute_scalar(i, &mut ctx).unwrap();
            let s = scalar.as_struct();
            let id = s
                .field_by_idx(0)
                .unwrap()
                .as_primitive()
                .typed_value::<u64>()
                .unwrap();
            let a = s
                .field_by_idx(1)
                .unwrap()
                .as_primitive()
                .typed_value::<i32>();
            let b = s
                .field_by_idx(2)
                .unwrap()
                .as_primitive()
                .typed_value::<i32>();
            let text = s
                .field_by_idx(3)
                .unwrap()
                .as_utf8()
                .value()
                .map(|v| v.as_str().to_owned());
            let flag = s.field_by_idx(4).unwrap().as_bool().value();
            Row {
                id,
                a,
                b,
                s: text,
                flag,
            }
        })
        .collect()
}

#[test]
fn shrinker_minimizes_failing_inputs() {
    let items: Vec<i32> = (0..64).collect();
    let minimal = shrink_vec(&items, |xs| xs.contains(&42));
    assert_eq!(minimal, vec![42]);

    let tree = Pred::And(
        Box::new(Pred::Or(
            Box::new(Pred::Eq("a", 1)),
            Box::new(Pred::IsNull("s")),
        )),
        Box::new(Pred::Not(Box::new(Pred::FlagTrue))),
    );
    let min_pred = shrink_pred(&tree, |p| {
        matches!(p, Pred::IsNull(_)) || format!("{p:?}").contains("IsNull")
    });
    assert!(matches!(min_pred, Pred::IsNull("s")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prop_encode_decode_roundtrip() {
    let session = engine::session();
    let seed = seed_from_env();
    let mut rng = Rng::new(seed);
    for case in 0..cases_from_env() {
        let rows = gen_rows(&mut rng, 128);
        let chunk_size = rng.range(32) + 1;
        let check = |candidate: &[Row]| {
            let input = rows_to_chunked(candidate, chunk_size);
            let bytes =
                futures::executor::block_on(engine::to_bytes(session.write_options(), input))
                    .unwrap();
            let file = engine::open_buffer(&session, bytes).unwrap();
            let out = futures::executor::block_on(
                file.scan().unwrap().into_array_stream().unwrap().read_all(),
            )
            .unwrap();
            array_to_rows(&session, &out) == candidate
        };
        if !check(&rows) {
            let minimal = shrink_vec(&rows, |r| !check(r));
            panic!("encode/decode failed (seed={seed}, case={case}), minimal={minimal:?}");
        }
    }
}

#[test]
fn prop_compress_canonicalize_equivalence() {
    let session = engine::session();
    let seed = seed_from_env() ^ 1;
    let mut rng = Rng::new(seed);
    let compressor = BtrBlocksCompressor::from_session(&session);
    for case in 0..cases_from_env() {
        let rows = gen_rows(&mut rng, 128);
        let check = |candidate: &[Row]| {
            let mut ctx = session.create_execution_ctx();
            let input = rows_to_array(candidate);
            let compressed = compressor.compress(&input, &mut ctx).unwrap();
            let canonical = compressed
                .clone()
                .execute::<Canonical>(&mut ctx)
                .unwrap()
                .into_array();
            if compressed.dtype() != input.dtype() || canonical.dtype() != input.dtype() {
                return false;
            }
            if array_to_rows(&session, &compressed) != candidate
                || array_to_rows(&session, &canonical) != candidate
            {
                return false;
            }
            if candidate.len() >= 2 {
                let start = candidate.len() / 3;
                let end = (candidate.len() * 2 / 3).max(start + 1);
                let sliced = compressed.slice(start..end).unwrap();
                if array_to_rows(&session, &sliced) != candidate[start..end] {
                    return false;
                }
            }
            true
        };
        if !check(&rows) {
            let minimal = shrink_vec(&rows, |r| !check(r));
            panic!("compress/canonicalize failed (seed={seed}, case={case}), minimal={minimal:?}");
        }
    }
}

#[test]
fn prop_reference_take_with_duplicates() {
    let session = engine::session();
    let seed = seed_from_env() ^ 2;
    let mut rng = Rng::new(seed);
    for case in 0..cases_from_env() {
        let rows = gen_rows(&mut rng, 96);
        let take_len = if rows.is_empty() { 0 } else { rng.range(120) };
        let indices: Vec<u64> = (0..take_len)
            .map(|_| rng.range(rows.len()) as u64)
            .collect();
        let chunk_size = rng.range(16) + 1;

        let check = |candidate_rows: &[Row], candidate_idx: &[u64]| {
            let input = rows_to_chunked(candidate_rows, chunk_size);
            let idx_arr =
                PrimitiveArray::new(Buffer::copy_from(candidate_idx), Validity::NonNullable)
                    .into_array();
            let taken = input.take(idx_arr).unwrap();
            let actual = array_to_rows(&session, &taken);
            let expected: Vec<Row> = candidate_idx
                .iter()
                .map(|&i| candidate_rows[i as usize].clone())
                .collect();
            actual == expected
        };

        if !check(&rows, &indices) {
            let min_idx = shrink_vec(&indices, |idx| !check(&rows, idx));
            panic!(
                "reference take failed (seed={seed}, case={case}), rows_len={}, min_idx={min_idx:?}",
                rows.len()
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prop_scan_matches_independent_evaluator() {
    let session = engine::session();
    let seed = seed_from_env() ^ 3;
    let mut rng = Rng::new(seed);
    for case in 0..cases_from_env() {
        let rows = gen_rows(&mut rng, 96);
        let pred = Pred::generate(&mut rng, 3);
        let start = rng.range(rows.len() + 4);
        let count = rng.range(rows.len() + 4);
        let limit = rng.range(rows.len() + 4);
        let chunk_size = rng.range(16) + 1;

        let check = |candidate_rows: &[Row], candidate_pred: &Pred| {
            let input = rows_to_chunked(candidate_rows, chunk_size);
            let bytes =
                futures::executor::block_on(engine::to_bytes(session.write_options(), input))
                    .unwrap();
            let file = engine::open_buffer(&session, bytes).unwrap();
            let end = (start + count).min(candidate_rows.len());
            let clamped_start = start.min(candidate_rows.len());
            let filter = candidate_pred.to_vortex().bind(file.dtype()).unwrap();
            let projection = select(FieldNames::from(["id"]), root())
                .bind(file.dtype())
                .unwrap();
            let actual_arr = futures::executor::block_on(
                file.scan()
                    .unwrap()
                    .with_row_range(clamped_start as u64..end as u64)
                    .with_filter(filter)
                    .with_projection(projection)
                    .with_limit(limit as u64)
                    .into_array_stream()
                    .unwrap()
                    .read_all(),
            )
            .unwrap();
            let mut ctx = session.create_execution_ctx();
            let actual_ids: Vec<u64> = (0..actual_arr.len())
                .map(|i| {
                    actual_arr
                        .execute_scalar(i, &mut ctx)
                        .unwrap()
                        .as_struct()
                        .field_by_idx(0)
                        .unwrap()
                        .as_primitive()
                        .typed_value::<u64>()
                        .unwrap()
                })
                .collect();
            let expected_ids: Vec<u64> = candidate_rows[clamped_start..end]
                .iter()
                .filter(|r| candidate_pred.eval(r) == Some(true))
                .take(limit)
                .map(|r| r.id)
                .collect();
            actual_ids == expected_ids
        };

        if !check(&rows, &pred) {
            let min_pred = shrink_pred(&pred, |p| !check(&rows, p));
            let min_rows = shrink_vec(&rows, |r| !check(r, &min_pred));
            panic!(
                "scan vs evaluator failed (seed={seed}, case={case}), pred={min_pred:?}, rows={min_rows:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prop_collect_matches_concatenated_stream() {
    let session = engine::session();
    let seed = seed_from_env() ^ 4;
    let mut rng = Rng::new(seed);
    for case in 0..cases_from_env() {
        let rows = gen_rows(&mut rng, 128);
        let pred = Pred::generate(&mut rng, 2);
        let chunk_size = rng.range(12) + 1;

        let input = rows_to_chunked(&rows, chunk_size);
        let bytes = engine::to_bytes(session.write_options(), input)
            .await
            .unwrap();
        let file = engine::open_buffer(&session, bytes).unwrap();
        let filter = pred.to_vortex().bind(file.dtype()).unwrap();

        let collected = file
            .scan()
            .unwrap()
            .with_filter(filter.clone())
            .into_array_stream()
            .unwrap()
            .read_all()
            .await
            .unwrap();

        let mut stream = file
            .scan()
            .unwrap()
            .with_filter(filter)
            .into_array_stream()
            .unwrap();
        let mut streamed_rows = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            streamed_rows.extend(array_to_rows(&session, &batch));
        }
        assert_eq!(
            array_to_rows(&session, &collected),
            streamed_rows,
            "collect vs stream mismatch (seed={seed}, case={case}, pred={pred:?})"
        );
    }
}
