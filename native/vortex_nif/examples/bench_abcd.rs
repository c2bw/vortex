//! Four-layer (A / B) Rust benchmark harness for M1, M2, and M3.
//!
//! - Layer A: minimal upstream Vortex with semantically matched query/take logic.
//! - Layer B: standalone Rust calling the exact production binding engine (`vortex_nif::engine`
//!   and `vortex_nif::selection`) used by the Elixir NIF (Layer C).
//!
//! Both layers compute a full canonical SHA-256 digest over schema, order, nullability, and
//! every column's values outside timed loops so Layer C and Layer D can verify exact parity.
//!
//! Usage:
//!   cargo run --release --offline --locked --example bench_abcd -- <manifest_txt>

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::Path;
use std::time::Instant;

use futures::StreamExt;
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::stream::ArrayStreamExt;
use vortex::array::{ArrayRef, Canonical, IntoArray, RecursiveCanonical, VortexSessionExecute};
use vortex::buffer::Buffer;
use vortex::dtype::{DType, FieldNames, Nullability, PType};
use vortex::expr::{BoundExpression, bound::pack as bound_pack, col, eq, gt_eq, lit, root, select};
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;
use vortex_nif::engine;
use vortex_nif::selection::Selection;

// Pure-Rust SHA-256 (FIPS 180-4) so Cargo.lock stays frozen while matching Elixir `:crypto.hash(:sha256, _)`.
struct Sha256 {
    state: [u32; 8],
    buf: [u8; 64],
    buf_len: usize,
    total_len: u64,
}

impl Sha256 {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    fn new() -> Self {
        Self {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buf: [0u8; 64],
            buf_len: 0,
            total_len: 0,
        }
    }

    fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
        for (i, &wi) in w.iter().enumerate() {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(Self::K[i])
                .wrapping_add(wi);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
        state[5] = state[5].wrapping_add(f);
        state[6] = state[6].wrapping_add(g);
        state[7] = state[7].wrapping_add(h);
    }

    fn update(&mut self, mut data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len() as u64);
        if self.buf_len > 0 {
            let take = (64 - self.buf_len).min(data.len());
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
            self.buf_len += take;
            data = &data[take..];
            if self.buf_len == 64 {
                let block = self.buf;
                Self::compress(&mut self.state, &block);
                self.buf_len = 0;
            }
        }
        while data.len() >= 64 {
            let block: [u8; 64] = data[..64].try_into().unwrap();
            Self::compress(&mut self.state, &block);
            data = &data[64..];
        }
        if !data.is_empty() {
            self.buf[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    fn finalize_hex(mut self) -> String {
        let bit_len = self.total_len.wrapping_mul(8);
        self.update(&[0x80]);
        if self.buf_len > 56 {
            let pad = [0u8; 64];
            self.update(&pad[..64 - self.buf_len]);
        }
        let pad = [0u8; 56];
        if self.buf_len < 56 {
            self.update(&pad[..56 - self.buf_len]);
        }
        self.update(&bit_len.to_be_bytes());
        let mut hex = String::with_capacity(64);
        for word in self.state {
            let _ = write!(hex, "{word:08x}");
        }
        hex
    }
}

fn dtype_tag(dtype: &DType) -> String {
    let prefix = if dtype.is_nullable() { "nullable:" } else { "" };
    let base = match dtype {
        DType::Null => "null".to_string(),
        DType::Bool(_) => "bool".to_string(),
        DType::Primitive(PType::U8, _) => "u8".to_string(),
        DType::Primitive(PType::U16, _) => "u16".to_string(),
        DType::Primitive(PType::U32, _) => "u32".to_string(),
        DType::Primitive(PType::U64, _) => "u64".to_string(),
        DType::Primitive(PType::I8, _) => "i8".to_string(),
        DType::Primitive(PType::I16, _) => "i16".to_string(),
        DType::Primitive(PType::I32, _) => "i32".to_string(),
        DType::Primitive(PType::I64, _) => "i64".to_string(),
        DType::Primitive(PType::F32, _) => "f32".to_string(),
        DType::Primitive(PType::F64, _) => "f64".to_string(),
        DType::Utf8(_) => "utf8".to_string(),
        DType::Binary(_) => "binary".to_string(),
        other => format!("{other:?}"),
    };
    format!("{prefix}{base}")
}

fn hash_column(hasher: &mut Sha256, ctx: &mut vortex::array::ExecutionCtx, col: &ArrayRef) {
    let canonical = col.clone().execute::<Canonical>(ctx).unwrap();
    let len = canonical.len();
    match canonical {
        Canonical::Primitive(p) => {
            let valid = p
                .as_ref()
                .validity()
                .unwrap()
                .execute_mask(len, ctx)
                .unwrap();
            macro_rules! hash_prim {
                ($ty:ty) => {{
                    let slice = p.as_slice::<$ty>();
                    for (i, v) in slice.iter().enumerate() {
                        if valid.value(i) {
                            hasher.update(&[1]);
                            hasher.update(&v.to_le_bytes());
                        } else {
                            hasher.update(&[0]);
                        }
                    }
                }};
            }
            match p.ptype() {
                PType::U8 => hash_prim!(u8),
                PType::U16 => hash_prim!(u16),
                PType::U32 => hash_prim!(u32),
                PType::U64 => hash_prim!(u64),
                PType::I8 => hash_prim!(i8),
                PType::I16 => hash_prim!(i16),
                PType::I32 => hash_prim!(i32),
                PType::I64 => hash_prim!(i64),
                PType::F32 => {
                    let slice = p.as_slice::<f32>();
                    for (i, v) in slice.iter().enumerate() {
                        if valid.value(i) {
                            hasher.update(&[1]);
                            hasher.update(&v.to_bits().to_le_bytes());
                        } else {
                            hasher.update(&[0]);
                        }
                    }
                }
                PType::F64 => {
                    let slice = p.as_slice::<f64>();
                    for (i, v) in slice.iter().enumerate() {
                        if valid.value(i) {
                            hasher.update(&[1]);
                            hasher.update(&v.to_bits().to_le_bytes());
                        } else {
                            hasher.update(&[0]);
                        }
                    }
                }
                other => panic!("unsupported primitive ptype in digest: {other:?}"),
            }
        }
        Canonical::Bool(b) => {
            let valid = b
                .as_ref()
                .validity()
                .unwrap()
                .execute_mask(len, ctx)
                .unwrap();
            let bits = b.to_bit_buffer();
            for i in 0..len {
                if valid.value(i) {
                    hasher.update(&[1, u8::from(bits.value(i))]);
                } else {
                    hasher.update(&[0]);
                }
            }
        }
        Canonical::VarBinView(v) => {
            let valid = v
                .as_ref()
                .validity()
                .unwrap()
                .execute_mask(len, ctx)
                .unwrap();
            for i in 0..len {
                if valid.value(i) {
                    let bytes = v.bytes_at(i);
                    hasher.update(&[1]);
                    hasher.update(&(bytes.len() as u32).to_le_bytes());
                    hasher.update(bytes.as_slice());
                } else {
                    hasher.update(&[0]);
                }
            }
        }
        other => {
            let arr = other.into_array();
            let mut probe = arr.repeated_probe();
            for i in 0..len {
                let s = probe.execute_scalar(i, ctx).unwrap();
                if s.is_null() {
                    hasher.update(&[0]);
                } else {
                    hasher.update(&[1]);
                    let repr = format!("{s}");
                    hasher.update(&(repr.len() as u32).to_le_bytes());
                    hasher.update(repr.as_bytes());
                }
            }
        }
    }
}

fn digest_struct(session: &VortexSession, array: &ArrayRef) -> (u64, String) {
    let mut ctx = session.create_execution_ctx();
    let canonical = array
        .clone()
        .execute::<Canonical>(&mut ctx)
        .unwrap()
        .into_struct();
    let rows = canonical.len() as u64;
    let fields = canonical.struct_fields();
    let mut hasher = Sha256::new();
    hasher.update(b"VTXDIGEST1\n");
    hasher.update(&rows.to_le_bytes());
    hasher.update(&(fields.nfields() as u32).to_le_bytes());
    for idx in 0..fields.nfields() {
        let name: &str = fields.field_name(idx).unwrap().as_ref();
        let dtype = fields.field_by_index(idx).unwrap();
        let tag = dtype_tag(&dtype);
        hasher.update(&(name.len() as u32).to_le_bytes());
        hasher.update(name.as_bytes());
        hasher.update(&(tag.len() as u32).to_le_bytes());
        hasher.update(tag.as_bytes());
        let child = canonical.unmasked_field(idx);
        hash_column(&mut hasher, &mut ctx, child);
    }
    (rows, hasher.finalize_hex())
}

struct Stats {
    median_us: f64,
    p95_us: f64,
    min_us: u64,
    max_us: u64,
    samples_us: Vec<u64>,
}

fn summarize(samples_us: Vec<u64>) -> Stats {
    let mut sorted = samples_us.clone();
    sorted.sort_unstable();
    let n = sorted.len();
    let median_us = if n == 0 {
        0.0
    } else if n.is_multiple_of(2) {
        (sorted[n / 2 - 1] as f64 + sorted[n / 2] as f64) / 2.0
    } else {
        sorted[n / 2] as f64
    };
    let p95_idx = (((n.saturating_sub(1)) as f64) * 0.95).round() as usize;
    let p95_us = sorted.get(p95_idx).copied().unwrap_or(0) as f64;
    Stats {
        median_us,
        p95_us,
        min_us: sorted.first().copied().unwrap_or(0),
        max_us: sorted.last().copied().unwrap_or(0),
        samples_us,
    }
}

struct LayerResult {
    name: String,
    layer: String,
    rows: u64,
    digest: String,
    notes: String,
    stats: Stats,
}

fn build_filter(file: &vortex::file::VortexFile, spec: &str) -> Option<BoundExpression> {
    match spec {
        "none" => None,
        "status_eq_599" => Some(eq(col("status"), lit(599u16)).bind(file.dtype()).unwrap()),
        "status_gte_500" => Some(
            gt_eq(col("status"), lit(500u16))
                .bind(file.dtype())
                .unwrap(),
        ),
        "status_gte_300" => Some(
            gt_eq(col("status"), lit(300u16))
                .bind(file.dtype())
                .unwrap(),
        ),
        other => panic!("unknown filter spec: {other}"),
    }
}

fn build_projection(file: &vortex::file::VortexFile, spec: &str) -> BoundExpression {
    match spec {
        "all" => root().bind(file.dtype()).unwrap(),
        cols => {
            let names: Vec<String> = cols.split(',').map(str::to_string).collect();
            let children: Vec<(String, BoundExpression)> = names
                .iter()
                .map(|n| (n.clone(), col(n.as_str()).bind(file.dtype()).unwrap()))
                .collect();
            bound_pack(children, Nullability::NonNullable)
        }
    }
}

fn build_upstream_projection(
    file: &vortex::file::VortexFile,
    spec: &str,
) -> Option<BoundExpression> {
    match spec {
        "all" => None,
        cols => {
            let names: Vec<&str> = cols.split(',').collect();
            Some(
                select(FieldNames::from_iter(names), root())
                    .bind(file.dtype())
                    .unwrap(),
            )
        }
    }
}

fn escape_json(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

fn encode_json(results: &[LayerResult], cold_open: &Stats, micro: &[(String, Stats)]) -> String {
    let mut out = String::from("{\n");
    let _ = writeln!(
        out,
        "  \"cold_open_a\": {{\"median_us\":{:.2},\"p95_us\":{:.2},\"min_us\":{},\"max_us\":{},\"samples_us\":[{}]}},",
        cold_open.median_us,
        cold_open.p95_us,
        cold_open.min_us,
        cold_open.max_us,
        cold_open
            .samples_us
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",")
    );
    out.push_str("  \"micro\": [\n");
    for (idx, (name, st)) in micro.iter().enumerate() {
        if idx > 0 {
            out.push_str(",\n");
        }
        let _ = write!(
            out,
            "    {{\"name\":\"{}\",\"median_us\":{:.2},\"p95_us\":{:.2},\"min_us\":{},\"max_us\":{},\"samples_us\":[{}]}}",
            escape_json(name),
            st.median_us,
            st.p95_us,
            st.min_us,
            st.max_us,
            st.samples_us
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(",")
        );
    }
    out.push_str("\n  ],\n  \"results\": [\n");
    for (idx, r) in results.iter().enumerate() {
        if idx > 0 {
            out.push_str(",\n");
        }
        let _ = write!(
            out,
            "    {{\"name\":\"{}\",\"layer\":\"{}\",\"rows\":{},\"digest\":\"{}\",\"notes\":\"{}\",\"median_us\":{:.2},\"p95_us\":{:.2},\"min_us\":{},\"max_us\":{},\"samples_us\":[{}]}}",
            escape_json(&r.name),
            escape_json(&r.layer),
            r.rows,
            r.digest,
            escape_json(&r.notes),
            r.stats.median_us,
            r.stats.p95_us,
            r.stats.min_us,
            r.stats.max_us,
            r.stats
                .samples_us
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(",")
        );
    }
    out.push_str("\n  ]\n}");
    out
}

/// Runs on as many worker threads as the binding, which `bench/abcd.exs` passes in
/// `VORTEX_BENCH_WORKERS`, so that the layers differ only in what they measure.
fn main() {
    let workers = std::env::var("VORTEX_BENCH_WORKERS")
        .ok()
        .and_then(|workers| workers.parse().ok())
        .unwrap_or(2);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            // The binding polls operations on its workers. Polling them on this thread instead
            // would give the native layers one more thread.
            if std::env::var_os("VORTEX_BENCH_MAIN_THREAD").is_some() {
                run().await;
            } else {
                tokio::spawn(run()).await.unwrap();
            }
        });
}

async fn run() {
    let args: Vec<String> = std::env::args().collect();
    let manifest_text = std::fs::read_to_string(&args[1]).unwrap();

    let mut file_path = String::new();
    let mut max_rows: u64 = 1_000_000;
    let mut max_bytes: u64 = 512 * 1024 * 1024;
    let mut indices_files: HashMap<String, Vec<u64>> = HashMap::new();
    let mut case_lines: Vec<Vec<String>> = Vec::new();

    for line in manifest_text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let parts: Vec<String> = line.split('\t').map(str::to_string).collect();
        match parts[0].as_str() {
            "FILE" => file_path = parts[1].clone(),
            "LIMITS" => {
                max_rows = parts[1].parse().unwrap();
                max_bytes = parts[2].parse().unwrap();
            }
            "INDICES_FILE" => {
                let raw = std::fs::read_to_string(&parts[2]).unwrap();
                let vec: Vec<u64> = if raw.trim().is_empty() {
                    Vec::new()
                } else {
                    raw.trim().split(',').map(|s| s.parse().unwrap()).collect()
                };
                indices_files.insert(parts[1].clone(), vec);
            }
            "CASE" => case_lines.push(parts),
            other => panic!("unknown manifest directive: {other}"),
        }
    }

    let session = engine::session();
    let path = Path::new(&file_path);

    // Cold/fresh open timing (no segment cache)
    let mut cold_open_samples = Vec::with_capacity(10);
    for _ in 0..10 {
        let t0 = Instant::now();
        let f = engine::open_path(&session, path).await.unwrap();
        let _ = f.row_count();
        cold_open_samples.push(t0.elapsed().as_micros() as u64);
    }
    let cold_open_stats = summarize(cold_open_samples);

    // Microbenchmark: minimal Tokio spawn + reply
    let mut tokio_samples = Vec::with_capacity(100);
    for _ in 0..100 {
        let t0 = Instant::now();
        let v = tokio::spawn(async { 42u64 }).await.unwrap();
        assert_eq!(v, 42);
        tokio_samples.push(t0.elapsed().as_micros() as u64);
    }
    let micro = vec![(
        "rust_tokio_spawn_await".to_string(),
        summarize(tokio_samples),
    )];

    // Warm open handle reused across steady-state runs
    let file = engine::open_path(&session, path).await.unwrap();
    let limits = (max_rows, max_bytes);

    let mut results = Vec::new();

    for parts in case_lines {
        let kind = parts[1].as_str();
        let name = parts[2].clone();
        let iters: usize = parts[3].parse().unwrap();

        match kind {
            "scan" => {
                let filter_spec = parts[4].as_str();
                let proj_spec = parts[5].as_str();
                let limit_opt: Option<u64> = if parts[6] == "none" {
                    None
                } else {
                    Some(parts[6].parse().unwrap())
                };
                let filter = build_filter(&file, filter_spec);
                let proj_a = build_upstream_projection(&file, proj_spec);
                let proj_b = build_projection(&file, proj_spec);

                // Layer A: upstream Vortex read_all()
                let run_a = || {
                    let file = file.clone();
                    let filter = filter.clone();
                    let proj = proj_a.clone();
                    async move {
                        let mut builder = file.scan().unwrap();
                        if let Some(f) = filter {
                            builder = builder.with_filter(f);
                        }
                        if let Some(p) = proj {
                            builder = builder.with_projection(p);
                        }
                        if let Some(l) = limit_opt {
                            builder = builder.with_limit(l);
                        }
                        builder
                            .into_array_stream()
                            .unwrap()
                            .read_all()
                            .await
                            .unwrap()
                    }
                };
                let warm_a = run_a().await;
                let (rows_a, digest_a) = digest_struct(&session, &warm_a);

                // Layer A_bounded ablation: upstream scan + shared collect_bounded
                let run_a_bounded = || {
                    let file = file.clone();
                    let filter = filter.clone();
                    let proj = proj_a.clone();
                    async move {
                        let mut builder = file.scan().unwrap();
                        if let Some(f) = filter {
                            builder = builder.with_filter(f);
                        }
                        if let Some(p) = proj {
                            builder = builder.with_projection(p);
                        }
                        if let Some(l) = limit_opt {
                            builder = builder.with_limit(l);
                        }
                        let stream = ArrayStreamExt::boxed(builder.into_array_stream().unwrap());
                        engine::collect_bounded(stream, limits.0, limits.1, None)
                            .await
                            .unwrap()
                    }
                };
                let warm_ab = run_a_bounded().await;
                let (rows_ab, digest_ab) = digest_struct(&session, &warm_ab);
                assert_eq!(
                    (rows_a, &digest_a),
                    (rows_ab, &digest_ab),
                    "A vs A_bounded mismatch on {name}"
                );

                // Layer B: production engine::scan_collect (exact same code as NIF)
                let run_b = || {
                    let file = file.clone();
                    let filter = filter.clone();
                    let proj = proj_b.clone();
                    async move {
                        engine::scan_collect(&file, filter.as_ref(), &proj, None, limit_opt, limits)
                            .await
                            .unwrap()
                    }
                };
                let warm_b = run_b().await;
                let (rows_b, digest_b) = digest_struct(&session, &warm_b);
                assert_eq!(
                    (rows_a, &digest_a),
                    (rows_b, &digest_b),
                    "A vs B mismatch on {name}"
                );

                // Interleave A, A_bounded, B trials
                let mut t_a = Vec::with_capacity(iters);
                let mut t_ab = Vec::with_capacity(iters);
                let mut t_b = Vec::with_capacity(iters);
                for _ in 0..iters {
                    let s0 = Instant::now();
                    let out = run_a().await;
                    assert_eq!(out.len() as u64, rows_a);
                    t_a.push(s0.elapsed().as_micros() as u64);

                    let s1 = Instant::now();
                    let out = run_a_bounded().await;
                    assert_eq!(out.len() as u64, rows_a);
                    t_ab.push(s1.elapsed().as_micros() as u64);

                    let s2 = Instant::now();
                    let out = run_b().await;
                    assert_eq!(out.len() as u64, rows_a);
                    t_b.push(s2.elapsed().as_micros() as u64);
                }

                results.push(LayerResult {
                    name: name.clone(),
                    layer: "A".into(),
                    rows: rows_a,
                    digest: digest_a.clone(),
                    notes: "upstream read_all, default max_splits_in_flight".into(),
                    stats: summarize(t_a),
                });
                results.push(LayerResult {
                    name: name.clone(),
                    layer: "A_bounded".into(),
                    rows: rows_a,
                    digest: digest_a.clone(),
                    notes: "upstream stream + collect_bounded, default max_splits_in_flight".into(),
                    stats: summarize(t_ab),
                });
                results.push(LayerResult {
                    name,
                    layer: "B".into(),
                    rows: rows_b,
                    digest: digest_b,
                    notes: "production engine::scan_collect (same as C)".into(),
                    stats: summarize(t_b),
                });
            }
            "count" => {
                let filter_spec = parts[4].as_str();
                let filter = build_filter(&file, filter_spec);
                let empty_proj = bound_pack(
                    std::iter::empty::<(String, BoundExpression)>(),
                    Nullability::NonNullable,
                );

                // Layer A: semantically matched empty-projection count
                let run_a = || {
                    let file = file.clone();
                    let filter = filter.clone();
                    let proj = empty_proj.clone();
                    async move {
                        let mut builder = file.scan().unwrap().with_projection(proj);
                        if let Some(f) = filter {
                            builder = builder.with_filter(f);
                        }
                        let mut stream = builder.into_array_stream().unwrap();
                        let mut total = 0u64;
                        while let Some(batch) = stream.next().await {
                            total += batch.unwrap().len() as u64;
                        }
                        total
                    }
                };
                let rows_a = run_a().await;

                // Layer B: production engine::scan_count
                let run_b = || {
                    let file = file.clone();
                    let filter = filter.clone();
                    async move {
                        engine::scan_count(&file, filter.as_ref(), None, None)
                            .await
                            .unwrap()
                    }
                };
                let rows_b = run_b().await;
                assert_eq!(rows_a, rows_b, "count mismatch on {name}");
                let digest = format!("count:{rows_a}");

                let mut t_a = Vec::with_capacity(iters);
                let mut t_b = Vec::with_capacity(iters);
                for _ in 0..iters {
                    let s0 = Instant::now();
                    assert_eq!(run_a().await, rows_a);
                    t_a.push(s0.elapsed().as_micros() as u64);

                    let s1 = Instant::now();
                    assert_eq!(run_b().await, rows_b);
                    t_b.push(s1.elapsed().as_micros() as u64);
                }

                results.push(LayerResult {
                    name: name.clone(),
                    layer: "A".into(),
                    rows: rows_a,
                    digest: digest.clone(),
                    notes: "upstream empty-projection count".into(),
                    stats: summarize(t_a),
                });
                results.push(LayerResult {
                    name,
                    layer: "B".into(),
                    rows: rows_b,
                    digest,
                    notes: "production engine::scan_count (same as C)".into(),
                    stats: summarize(t_b),
                });
            }
            "take" => {
                let indices_key = parts[4].as_str();
                let requested = indices_files.get(indices_key).unwrap().clone();

                // Layer A: semantically matched upstream take (sort/dedup + scan + restore order/dups, without logical byte guard)
                let run_a = || {
                    let file = file.clone();
                    let req = requested.clone();
                    async move {
                        if req.is_empty() {
                            return vortex::array::stream::ArrayStreamAdapter::new(
                                file.dtype().clone(),
                                futures::stream::empty(),
                            )
                            .read_all()
                            .await
                            .unwrap();
                        }
                        let is_strict_sorted = req.windows(2).all(|w| w[0] < w[1]);
                        if is_strict_sorted {
                            let sorted =
                                StrictSortedBuffer::try_new(Buffer::copy_from(&req)).unwrap();
                            file.scan()
                                .unwrap()
                                .with_row_indices(sorted)
                                .into_array_stream()
                                .unwrap()
                                .read_all()
                                .await
                                .unwrap()
                        } else {
                            let mut sorted = req.clone();
                            sorted.sort_unstable();
                            sorted.dedup();
                            let sb =
                                StrictSortedBuffer::try_new(Buffer::copy_from(&sorted)).unwrap();
                            let unique = file
                                .scan()
                                .unwrap()
                                .with_row_indices(sb)
                                .into_array_stream()
                                .unwrap()
                                .read_all()
                                .await
                                .unwrap();
                            let inv: Vec<u64> = req
                                .iter()
                                .map(|idx| sorted.binary_search(idx).unwrap() as u64)
                                .collect();
                            let inv_arr = vortex::array::arrays::PrimitiveArray::new(
                                Buffer::from_iter(inv),
                                vortex::array::validity::Validity::NonNullable,
                            )
                            .into_array();
                            unique.take(inv_arr).unwrap()
                        }
                    }
                };
                let warm_a = run_a().await;
                let (rows_a, digest_a) = digest_struct(&session, &warm_a);

                // Layer A_decoded: upstream returns lazy filters over encoded chunks, which keep
                // whole chunks alive. This also decodes the rows, in parallel, as B does.
                let run_a_decoded = || {
                    let (file, session) = (file.clone(), session.clone());
                    let mut sorted = requested.clone();
                    async move {
                        sorted.sort_unstable();
                        sorted.dedup();
                        let sorted = StrictSortedBuffer::try_new(Buffer::from(sorted)).unwrap();
                        let scan = file.scan().unwrap().with_row_indices(sorted);
                        scan.into_array_stream()
                            .unwrap()
                            .map(|batch| {
                                let session = session.clone();
                                tokio::spawn(async move {
                                    let mut ctx = session.create_execution_ctx();
                                    batch.unwrap().execute::<RecursiveCanonical>(&mut ctx)
                                })
                            })
                            .buffered(tokio::runtime::Handle::current().metrics().num_workers())
                            .map(|batch| batch.unwrap().unwrap())
                            .collect::<Vec<_>>()
                            .await
                    }
                };

                // Layer B: production Selection::new + engine::file_take (exact same code as C)
                let run_b = || {
                    let session = session.clone();
                    let file = file.clone();
                    let req = requested.clone();
                    async move {
                        let sel = Selection::new(req, file.row_count(), limits).unwrap();
                        engine::file_take(&session, &file, &sel, limits)
                            .await
                            .unwrap()
                    }
                };
                let warm_b = run_b().await;
                let (rows_b, digest_b) = digest_struct(&session, &warm_b);
                assert_eq!(
                    (rows_a, &digest_a),
                    (rows_b, &digest_b),
                    "A vs B take mismatch on {name}"
                );

                let mut t_a = Vec::with_capacity(iters);
                let mut t_ad = Vec::with_capacity(iters);
                let mut t_b = Vec::with_capacity(iters);
                for _ in 0..iters {
                    let s0 = Instant::now();
                    let out = run_a().await;
                    assert_eq!(out.len() as u64, rows_a);
                    t_a.push(s0.elapsed().as_micros() as u64);

                    let s1 = Instant::now();
                    let out = run_b().await;
                    assert_eq!(out.len() as u64, rows_b);
                    t_b.push(s1.elapsed().as_micros() as u64);
                    drop(out);

                    if !requested.is_empty() {
                        let s2 = Instant::now();
                        let out = run_a_decoded().await;
                        t_ad.push(s2.elapsed().as_micros() as u64);
                        drop(out);
                    }
                }

                results.push(LayerResult {
                    name: name.clone(),
                    layer: "A".into(),
                    rows: rows_a,
                    digest: digest_a,
                    notes: "upstream take with semantic sort/dedup/restore, no byte guard".into(),
                    stats: summarize(t_a),
                });
                results.push(LayerResult {
                    name: name.clone(),
                    layer: "A_decoded".into(),
                    rows: rows_a,
                    digest: String::new(),
                    notes: "upstream take of the unique rows, decoded, no order restore".into(),
                    stats: summarize(t_ad),
                });
                results.push(LayerResult {
                    name,
                    layer: "B".into(),
                    rows: rows_b,
                    digest: digest_b,
                    notes: "production Selection + engine::file_take (same as C)".into(),
                    stats: summarize(t_b),
                });
            }
            other => panic!("unknown case kind: {other}"),
        }
    }

    println!("{}", encode_json(&results, &cold_open_stats, &micro));
}
