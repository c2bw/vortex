# M1 Four-Layer (A / B / C / D) Comparable Benchmark Suite
#
# Layers:
#   A         - Minimal upstream Vortex with equivalent query semantics
#   A_bounded - Upstream stream + shared collect_bounded (explicit scan ablation)
#   A_decoded - Upstream take whose rows are also decoded, as B's are (takes only)
#   B         - Standalone Rust calling the exact production binding engine used by C
#   C         - Public Elixir call yielding an opaque native handle
#   D         - Same call plus conversion to BEAM columns (materialization cost)
#
# Usage:
#   MIX_ENV=prod mix run --no-compile bench/abcd.exs [options]
#
# Options:
#   --rows N           Number of rows (default: 1000000)
#   --samples N        Measured trials per case (default: 10)
#   --seed N           RNG seed (default: 20261220)
#   --profile NAME     focused | full (default: focused)
#   --case NAME        Run only one named case
#   --output PATH      Output JSON path (default: bench/results/abcd-baseline-linux-x86_64.json)
#   --summary PATH     Output Markdown summary path (optional)
#   --test-mismatch    Verify that an intentionally mismatched result fails parity validation

alias Vortex.{Array, Native, Request, Scan, Writer}
import Vortex.Expr

defmodule VortexBenchABCD do
  @schema [
    {"id", :u64},
    {"ts_sorted", :i64},
    {"ts_shuffled", :i64},
    {"status", :u16},
    {"duration_ms", {:nullable, :u32}},
    {"payload", :utf8},
    {"noise", :u64}
  ]

  def parse_args(argv) do
    {opts, args, invalid} =
      OptionParser.parse(argv,
        strict: [
          rows: :integer,
          samples: :integer,
          seed: :integer,
          profile: :string,
          case: :string,
          output: :string,
          summary: :string,
          test_mismatch: :boolean
        ]
      )

    if args != [] or invalid != [] or (opts[:rows] || 1) < 1 or (opts[:samples] || 1) < 1 or
         (opts[:profile] || "focused") not in ["focused", "full"] do
      raise ArgumentError, "expected positive --rows and --samples, and --profile focused or full"
    end

    %{
      rows: opts[:rows] || 1_000_000,
      samples: opts[:samples] || 10,
      seed: opts[:seed] || 20_261_220,
      profile: opts[:profile] || "focused",
      only_case: opts[:case],
      output: opts[:output] || "bench/results/abcd-linux-x86_64.json",
      summary: opts[:summary],
      test_mismatch: opts[:test_mismatch] || false
    }
  end

  def run(cfg) do
    {:ok, _} = Application.ensure_all_started(:vortex)

    dir = Path.join(System.tmp_dir!(), "vortex-abcd-#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)

    try do
      path = Path.join(dir, "dataset.vortex")
      IO.puts("Generating deterministic #{cfg.rows}-row dataset (seed=#{cfg.seed})...")
      {write_us, write_summary} = generate_fixture(path, cfg.rows, cfg.seed)
      file_sha = sha256_file(path)

      IO.puts(
        "Dataset ready: #{write_summary.rows} rows, #{write_summary.bytes} bytes, " <>
          "sha256=#{String.slice(file_sha, 0, 12)}..., write=#{Float.round(write_us / 1000, 1)}ms"
      )

      indices_map = build_indices(cfg.rows, cfg.seed)
      all_cases = build_cases(cfg)

      cases =
        case cfg.only_case do
          nil -> all_cases
          name -> Enum.filter(all_cases, &(&1.name == name))
        end

      if cases == [] do
        raise "no cases matched --case #{inspect(cfg.only_case)}"
      end

      # Write single shared manifest consumed by Rust (A/B) and Elixir (C/D)
      manifest_path = Path.join(dir, "manifest.tsv")
      max_rows = max(cfg.rows, 1_000_000)
      max_bytes = 512 * 1024 * 1024
      write_manifest(manifest_path, dir, path, max_rows, max_bytes, indices_map, cases)

      # Run Rust A & B layers
      IO.puts("Running Rust Layer A (upstream) and Layer B (production engine)...")

      {rust_out, 0} =
        System.cmd(
          "cargo",
          [
            "run",
            "--release",
            "--offline",
            "--locked",
            "--manifest-path",
            "native/vortex_nif/Cargo.toml",
            "--example",
            "bench_abcd",
            "--",
            manifest_path
          ],
          env: [{"VORTEX_BENCH_WORKERS", "#{Vortex.Runtime.stats().worker_threads}"}],
          stderr_to_stdout: false
        )

      rust_data = Jason.decode!(rust_out)
      rust_cold_open = summarize(rust_data["cold_open_a"]["samples_us"])
      rust_micro = Map.new(rust_data["micro"], &{&1["name"], summarize(&1["samples_us"])})

      rust_by_key =
        Map.new(rust_data["results"], fn r -> {{r["name"], r["layer"]}, r} end)

      # Microbenchmarks (Elixir / BEAM / NIF overhead)
      IO.puts("Running BEAM/NIF microbenchmarks...")
      micro = run_microbenchmarks(path, rust_cold_open, rust_micro)

      # Run Elixir Layer C (native handle) and Layer D (materialized columns)
      IO.puts("Running Elixir Layer C (native handle) and Layer D (materialized)...")
      limits = [max_rows: max_rows, max_bytes: max_bytes]

      case_reports =
        Vortex.with_file!(path, fn file ->
          for c <- cases do
            run_case_cd(c, file, indices_map, limits, rust_by_key, cfg.test_mismatch)
          end
        end)

      report = %{
        schema_version: 2,
        generated_at: DateTime.utc_now() |> DateTime.to_iso8601(),
        provenance: collect_provenance(),
        dataset: %{
          rows: cfg.rows,
          seed: cfg.seed,
          file_bytes: write_summary.bytes,
          file_sha256: file_sha,
          edition: write_summary.edition,
          compression: "default",
          write_us: write_us,
          schema: Enum.map(@schema, fn {n, t} -> %{name: n, dtype: inspect(t)} end)
        },
        limits: %{max_rows: max_rows, max_bytes: max_bytes},
        protocol: %{
          source: "warm local file; fresh handle open measured separately",
          sample_unit: "microseconds",
          warmup: "one verified result per timed path",
          order: "Rust trials before Elixir trials; Rust layers interleaved within each case",
          concurrency: "upstream default",
          result_lifetime: "released before the next sample in every layer",
          allocator: "mimalloc in every layer",
          eager_prefetch: "upstream default",
          row_range: "full file",
          consumption: "A–C return native results; D converts to BEAM columns"
        },
        microbenchmarks: micro,
        cases: case_reports
      }

      File.mkdir_p!(Path.dirname(cfg.output))
      File.write!(cfg.output, Jason.encode!(report, pretty: true) <> "\n")
      IO.puts("Wrote #{cfg.output}")

      if cfg.summary do
        File.mkdir_p!(Path.dirname(cfg.summary))
        File.write!(cfg.summary, render_markdown(report))
        IO.puts("Wrote #{cfg.summary}")
      end

      print_table(case_reports)
    after
      File.rm_rf!(dir)
    end
  end

  defp generate_fixture(path, rows, seed) do
    payload_pool = for i <- 0..15, do: "service-region-zone-#{i}-" <> String.duplicate("a", 32)
    pool_tuple = List.to_tuple(payload_pool)
    pool_len = tuple_size(pool_tuple)

    batches =
      0..(rows - 1)
      |> Stream.chunk_every(65_536)
      |> Stream.map(fn ids ->
        ts_sorted = Enum.map(ids, &(1_700_000_000_000 + &1 * 10))
        ts_shuffled = Enum.map(ids, &(1_700_000_000_000 + rem(&1 * 2_654_435_761, rows) * 10))

        status =
          Enum.map(ids, fn id ->
            b = rem(id, 1000)

            cond do
              b == 0 -> 599
              b < 10 -> 503
              b < 500 -> 302
              true -> 200
            end
          end)

        duration = Enum.map(ids, &if(rem(&1, 10) == 0, do: nil, else: rem(&1 * 13, 5000)))
        payload = Enum.map(ids, &elem(pool_tuple, rem(&1, pool_len)))
        noise = Enum.map(ids, &rem(&1 * 6_364_136_223_846_793_005 + seed, 1_000_000_000_000))

        Array.from_columns!(
          [
            {"id", ids},
            {"ts_sorted", ts_sorted},
            {"ts_shuffled", ts_shuffled},
            {"status", status},
            {"duration_ms", duration},
            {"payload", payload},
            {"noise", noise}
          ],
          schema: @schema
        )
      end)

    :timer.tc(fn ->
      {:ok, summary} =
        Writer.write_stream(path, batches,
          schema: @schema,
          compression: :default,
          chunk_rows: 8192,
          durability: :none
        )

      summary
    end)
  end

  defp build_indices(rows, seed) do
    :rand.seed(:exsss, {seed, 11, 22})

    sorted_unique = fn count ->
      if count == 0 do
        []
      else
        step = max(div(rows, count), 1)

        for(i <- 0..(count - 1), do: rem(i * step + :rand.uniform(step) - 1, rows))
        |> Enum.uniq()
        |> Enum.sort()
      end
    end

    t10 = sorted_unique.(10)
    t1000 = sorted_unique.(min(1_000, rows))
    t100k = sorted_unique.(min(100_000, rows))

    # Deterministic shuffle for 100k
    :rand.seed(:exsss, {seed, 33, 44})
    t100k_shuffled = Enum.shuffle(t100k)
    t100k_reverse = Enum.reverse(t100k)

    # Clustered: 1000 clusters of 100 consecutive rows
    cluster_n = min(100_000, rows)
    clusters = max(div(cluster_n, 100), 1)
    stride = max(div(rows, clusters), 100)

    t100k_clustered =
      for c <- 0..(clusters - 1), off <- 0..99 do
        min(c * stride + off, rows - 1)
      end
      |> Enum.take(cluster_n)

    # Duplicate-heavy: 1,000 unique positions repeated 100x each, shuffled
    base_1k = Enum.take(t1000, min(1_000, length(t1000)))
    :rand.seed(:exsss, {seed, 55, 66})

    t100k_dup =
      base_1k
      |> List.duplicate(100)
      |> List.flatten()
      |> Enum.shuffle()
      |> Enum.take(cluster_n)

    t10k_repeated_single = List.duplicate(min(42, rows - 1), min(10_000, rows))

    %{
      "take_0" => [],
      "take_10" => t10,
      "take_1000" => t1000,
      "take_100000" => t100k,
      "take_100000_shuffled" => t100k_shuffled,
      "take_100000_reverse" => t100k_reverse,
      "take_100000_clustered" => t100k_clustered,
      "take_100000_dups" => t100k_dup,
      "take_10000_repeated" => t10k_repeated_single
    }
  end

  defp build_cases(cfg) do
    s = cfg.samples

    focused = [
      %{
        kind: :scan,
        name: "full_scan",
        iters: s,
        filter: "none",
        proj: "all",
        limit: nil,
        materialize: false
      },
      %{
        kind: :scan,
        name: "proj_2col",
        iters: s,
        filter: "none",
        proj: "id,duration_ms",
        limit: nil,
        materialize: cfg.rows <= 1_000_000
      },
      %{
        kind: :scan,
        name: "select_0_1pct",
        iters: s,
        filter: "status_eq_599",
        proj: "id,duration_ms",
        limit: nil,
        materialize: true
      },
      %{
        kind: :scan,
        name: "select_1pct",
        iters: s,
        filter: "status_gte_500",
        proj: "id,duration_ms",
        limit: nil,
        materialize: true
      },
      %{
        kind: :scan,
        name: "select_50pct",
        iters: s,
        filter: "status_gte_300",
        proj: "id,duration_ms",
        limit: nil,
        materialize: cfg.rows <= 1_000_000
      },
      %{
        kind: :count,
        name: "count_1pct",
        iters: s,
        filter: "status_gte_500",
        proj: "empty",
        limit: nil,
        materialize: false
      },
      %{kind: :take, name: "take_10", iters: s, indices_key: "take_10", materialize: true},
      %{kind: :take, name: "take_1000", iters: s, indices_key: "take_1000", materialize: true},
      %{
        kind: :take,
        name: "take_100000",
        iters: s,
        indices_key: "take_100000",
        materialize: true
      },
      %{
        kind: :take,
        name: "take_100000_shuffled",
        iters: s,
        indices_key: "take_100000_shuffled",
        materialize: false
      },
      %{
        kind: :take,
        name: "take_100000_dups",
        iters: s,
        indices_key: "take_100000_dups",
        materialize: false
      }
    ]

    extra = [
      %{
        kind: :scan,
        name: "scan_limit_1000",
        iters: s,
        filter: "status_gte_500",
        proj: "id,duration_ms",
        limit: 1000,
        materialize: true
      },
      %{kind: :take, name: "take_0", iters: s, indices_key: "take_0", materialize: true},
      %{
        kind: :take,
        name: "take_100000_reverse",
        iters: s,
        indices_key: "take_100000_reverse",
        materialize: false
      },
      %{
        kind: :take,
        name: "take_100000_clustered",
        iters: s,
        indices_key: "take_100000_clustered",
        materialize: false
      },
      %{
        kind: :take,
        name: "take_10000_repeated",
        iters: s,
        indices_key: "take_10000_repeated",
        materialize: false
      }
    ]

    if cfg.profile == "full", do: focused ++ extra, else: focused
  end

  defp write_manifest(manifest_path, dir, file_path, max_rows, max_bytes, indices_map, cases) do
    needed_keys =
      cases
      |> Enum.filter(&(&1.kind == :take))
      |> Enum.map(& &1.indices_key)
      |> Enum.uniq()

    idx_lines =
      for key <- needed_keys do
        p = Path.join(dir, "idx-#{key}.txt")
        File.write!(p, Enum.map_join(Map.fetch!(indices_map, key), ",", &Integer.to_string/1))
        "INDICES_FILE\t#{key}\t#{p}"
      end

    case_lines =
      for c <- cases do
        case c.kind do
          :scan ->
            lim = if c.limit, do: Integer.to_string(c.limit), else: "none"
            "CASE\tscan\t#{c.name}\t#{c.iters}\t#{c.filter}\t#{c.proj}\t#{lim}"

          :count ->
            "CASE\tcount\t#{c.name}\t#{c.iters}\t#{c.filter}"

          :take ->
            "CASE\ttake\t#{c.name}\t#{c.iters}\t#{c.indices_key}"
        end
      end

    lines =
      ["FILE\t#{file_path}", "LIMITS\t#{max_rows}\t#{max_bytes}"] ++ idx_lines ++ case_lines

    File.write!(manifest_path, Enum.join(lines, "\n") <> "\n")
  end

  defp run_microbenchmarks(path, rust_cold_open, rust_micro) do
    file = Vortex.open!(path)

    try do
      {:ok, sample_arr} = Vortex.slice(file, 0, 10)

      plan =
        file
        |> Vortex.scan()
        |> Vortex.filter(gte(col("status"), lit(500, :u16)))
        |> Vortex.select(["id", "duration_ms"])

      bench = fn n, fun ->
        for _ <- 1..5, do: fun.()

        samples =
          for _ <- 1..n do
            {us, _} = :timer.tc(fun)
            us
          end

        summarize(samples)
      end

      elixir_cold_open =
        bench.(10, fn ->
          {:ok, f} = Vortex.open(path)
          :ok = Vortex.close(f)
        end)

      noop_nif = bench.(200, fn -> {:ok, _} = Native.active_jobs() end)
      array_info_nif = bench.(200, fn -> Native.array_info(sample_arr.reference) end)
      scan_compile_nif = bench.(200, fn -> {:ok, _} = Scan.compile(plan) end)

      # Isolated Request.call + minimal Tokio job (scan_count with no filter returns immediately inside Tokio)
      unfiltered_plan = Vortex.scan(file)
      {:ok, compiled_unfiltered} = Scan.compile(unfiltered_plan)

      request_roundtrip =
        bench.(200, fn ->
          {:ok, _} =
            Request.call(:count, 30_000, &Native.scan_count(compiled_unfiltered, &1, &2))
        end)

      # Direct NIF submit + receive without Task.Supervisor wrapper
      direct_nif_tokio =
        bench.(200, fn ->
          {:ok, job} = Native.scan_count(compiled_unfiltered, self(), 30_000)

          receive do
            {:vortex_reply, ^job, {:ok, _}} -> :ok
          end
        end)

      %{
        rust_cold_open_a: rust_cold_open,
        elixir_cold_open_c: elixir_cold_open,
        rust_micro: rust_micro,
        elixir_active_jobs_nif: noop_nif,
        elixir_array_info_nif: array_info_nif,
        elixir_scan_compile_nif: scan_compile_nif,
        elixir_direct_nif_tokio_roundtrip: direct_nif_tokio,
        elixir_request_call_roundtrip: request_roundtrip
      }
    after
      Vortex.close(file)
    end
  end

  defp run_case_cd(c, file, indices_map, limits, rust_by_key, test_mismatch) do
    a = Map.fetch!(rust_by_key, {c.name, "A"})
    b = Map.fetch!(rust_by_key, {c.name, "B"})
    ab = Map.get(rust_by_key, {c.name, "A_bounded"})

    # An empty take has nothing to decode.
    ad = Map.get(rust_by_key, {c.name, "A_decoded"})
    ad = if ad && ad["samples_us"] != [], do: ad

    {run_c, run_d} =
      case c.kind do
        :scan ->
          plan = build_plan(file, c)

          c_fn = fn ->
            {:ok, arr} = Vortex.collect(plan, limits)
            arr
          end

          d_fn =
            if c.materialize do
              fn ->
                {:ok, arr} = Vortex.collect(plan, limits)
                {:ok, cols} = Array.to_columns(arr, limits)
                cols
              end
            end

          {c_fn, d_fn}

        :count ->
          plan = build_plan(file, c)

          {fn ->
             {:ok, n} = Vortex.count(plan)
             n
           end, nil}

        :take ->
          indices = Map.fetch!(indices_map, c.indices_key)

          c_fn = fn ->
            {:ok, arr} = Vortex.take(file, indices, limits)
            arr
          end

          d_fn =
            if c.materialize do
              fn ->
                {:ok, arr} = Vortex.take(file, indices, limits)
                {:ok, cols} = Array.to_columns(arr, limits)
                cols
              end
            end

          {c_fn, d_fn}
      end

    # Warm-up and full-digest parity check BEFORE timing
    warm_c = run_c.()
    {rows_c, digest_c} = verify_elixir_result(warm_c, limits, test_mismatch)

    if rows_c != a["rows"] or digest_c != a["digest"] do
      raise "PARITY MISMATCH on #{c.name} (C vs A): expected {#{a["rows"]}, #{a["digest"]}}, got {#{rows_c}, #{digest_c}}"
    end

    if rows_c != b["rows"] or digest_c != b["digest"] do
      raise "PARITY MISMATCH on #{c.name} (C vs B): expected {#{b["rows"]}, #{b["digest"]}}, got {#{rows_c}, #{digest_c}}"
    end

    faults = minor_faults()

    # Each result is released before the next call, outside the timed part, as in Rust. The
    # samples run in their own process: collecting this one, which holds every index list,
    # would empty the CPU caches before each call.
    c_samples =
      Task.async(fn ->
        for _ <- 1..c.iters do
          {us, out} = :timer.tc(run_c)

          case out do
            n when is_integer(n) -> ^rows_c = n
            %Array{} = arr -> ^rows_c = Array.length(arr)
          end

          :erlang.garbage_collect()
          us
        end
      end)
      |> Task.await(:infinity)

    faults_per_call = faults && div(minor_faults() - faults, c.iters)
    c_stats = summarize(c_samples)

    d_stats =
      if run_d do
        warm_d = run_d.()
        {:struct, fields} = Array.dtype(warm_c)
        true = valid_columns?(warm_d, fields, rows_c)

        ^digest_c =
          digest_columns(rows_c, fields, fn name ->
            warm_d |> Map.fetch!(name) |> Stream.chunk_every(65_536)
          end)

        # Materialization can be expensive on large tables. Report the actual sample
        # count and leave tail statistics unavailable below their minimum sample sizes.
        d_iters = min(c.iters, 10)

        d_samples =
          Task.async(fn ->
            for _ <- 1..d_iters do
              {us, cols} = :timer.tc(run_d)
              true = valid_columns?(cols, fields, rows_c)
              us
            end
          end)
          |> Task.await(:infinity)

        summarize(d_samples)
      else
        nil
      end

    a_med = a["median_us"] * 1.0
    b_med = b["median_us"] * 1.0
    c_med = c_stats.median_us * 1.0
    d_med = if d_stats, do: d_stats.median_us * 1.0, else: nil

    %{
      name: c.name,
      kind: c.kind,
      rows: rows_c,
      digest: digest_c,
      iters: c.iters,
      contract: Map.drop(c, [:name, :kind, :iters]),
      indices_sha256: indices_digest(c, indices_map),
      layer_a: layer_stats(a),
      layer_a_bounded: ab && layer_stats(ab),
      layer_a_decoded: ad && layer_stats(ad),
      layer_b: layer_stats(b),
      layer_c: c_stats,
      layer_c_minor_faults_per_call: faults_per_call,
      layer_d: d_stats,
      ratios: %{
        b_over_a_latency: ratio(b_med, a_med),
        c_over_b_latency: ratio(c_med, b_med),
        c_over_a_latency: ratio(c_med, a_med),
        d_over_c_latency: d_med && ratio(d_med, c_med),
        c_vs_b_throughput: ratio(b_med, c_med),
        c_vs_a_throughput: ratio(a_med, c_med)
      },
      deltas_us: %{
        b_minus_a: Float.round(b_med - a_med, 2),
        c_minus_b: Float.round(c_med - b_med, 2),
        c_minus_a: Float.round(c_med - a_med, 2),
        d_minus_c: d_med && Float.round(d_med - c_med, 2)
      }
    }
  end

  defp build_plan(file, c) do
    plan = Vortex.scan(file)

    plan =
      case c.filter do
        "none" -> plan
        "status_eq_599" -> Vortex.filter(plan, eq(col("status"), lit(599, :u16)))
        "status_gte_500" -> Vortex.filter(plan, gte(col("status"), lit(500, :u16)))
        "status_gte_300" -> Vortex.filter(plan, gte(col("status"), lit(300, :u16)))
      end

    plan =
      case c.proj do
        "all" -> plan
        "empty" -> plan
        cols -> Vortex.select(plan, String.split(cols, ","))
      end

    if c.limit, do: Vortex.limit(plan, c.limit), else: plan
  end

  # Computes the exact same VTXDIGEST1 SHA-256 hash as Rust `digest_struct`.
  defp verify_elixir_result(n, _limits, test_mismatch) when is_integer(n) do
    val = if test_mismatch, do: n + 1, else: n
    {val, "count:#{val}"}
  end

  defp verify_elixir_result(%Array{} = arr, _limits, test_mismatch) do
    rows = Array.length(arr)
    {:struct, fields} = Array.dtype(arr)

    digest =
      digest_columns(rows, fields, fn name ->
        Stream.unfold(0, fn offset ->
          if offset < rows do
            count = min(65_536, rows - offset)

            values =
              arr
              |> Array.slice!(offset, count)
              |> Array.to_columns!(columns: [name], max_rows: count, max_bytes: 256 * 1024 * 1024)
              |> Map.fetch!(name)

            values =
              if test_mismatch and offset == 0 and name == "id" do
                [hd(values) + 1 | tl(values)]
              else
                values
              end

            {values, offset + count}
          end
        end)
      end)

    if test_mismatch and rows == 0, do: {1, digest}, else: {rows, digest}
  end

  defp digest_columns(rows, fields, chunks) do
    ctx = :crypto.hash_init(:sha256)
    ctx = :crypto.hash_update(ctx, "VTXDIGEST1\n")

    ctx =
      :crypto.hash_update(ctx, <<rows::little-unsigned-64, length(fields)::little-unsigned-32>>)

    fields
    |> Enum.reduce(ctx, fn {name, dtype}, acc ->
      tag = dtype_tag(dtype)

      field_header =
        <<byte_size(name)::little-unsigned-32, name::binary, byte_size(tag)::little-unsigned-32,
          tag::binary>>

      Enum.reduce(chunks.(name), :crypto.hash_update(acc, field_header), fn values, hash ->
        :crypto.hash_update(hash, encode_column_values(values, unwrap_nullable(dtype)))
      end)
    end)
    |> :crypto.hash_final()
    |> Base.encode16(case: :lower)
  end

  defp valid_columns?(columns, fields, rows) do
    map_size(columns) == length(fields) and
      Enum.all?(fields, fn {name, _} -> length(Map.fetch!(columns, name)) == rows end)
  end

  defp indices_digest(%{kind: :take, indices_key: key}, indices) do
    encoded = for index <- Map.fetch!(indices, key), into: <<>>, do: <<index::little-unsigned-64>>
    Base.encode16(:crypto.hash(:sha256, encoded), case: :lower)
  end

  defp indices_digest(_, _), do: nil

  # Memory the kernel had to map in for this process. Many faults per call mean that buffers
  # are returned to the OS and faulted in again instead of being reused.
  defp minor_faults do
    case File.read("/proc/self/stat") do
      {:ok, stat} ->
        stat
        |> String.split(") ")
        |> List.last()
        |> String.split()
        |> Enum.at(7)
        |> String.to_integer()

      {:error, _} ->
        nil
    end
  end

  defp layer_stats(result) do
    result["samples_us"]
    |> summarize()
    |> Map.put(:notes, result["notes"])
  end

  defp unwrap_nullable({:nullable, inner}), do: inner
  defp unwrap_nullable(other), do: other

  defp dtype_tag({:nullable, inner}), do: "nullable:" <> dtype_tag(inner)
  defp dtype_tag(atom) when is_atom(atom), do: Atom.to_string(atom)

  defp encode_column_values(vals, :u64) do
    IO.iodata_to_binary(
      Enum.map(vals, fn
        nil -> <<0>>
        v -> <<1, v::little-unsigned-64>>
      end)
    )
  end

  defp encode_column_values(vals, :i64) do
    IO.iodata_to_binary(
      Enum.map(vals, fn
        nil -> <<0>>
        v -> <<1, v::little-signed-64>>
      end)
    )
  end

  defp encode_column_values(vals, :u32) do
    IO.iodata_to_binary(
      Enum.map(vals, fn
        nil -> <<0>>
        v -> <<1, v::little-unsigned-32>>
      end)
    )
  end

  defp encode_column_values(vals, :i32) do
    IO.iodata_to_binary(
      Enum.map(vals, fn
        nil -> <<0>>
        v -> <<1, v::little-signed-32>>
      end)
    )
  end

  defp encode_column_values(vals, :u16) do
    IO.iodata_to_binary(
      Enum.map(vals, fn
        nil -> <<0>>
        v -> <<1, v::little-unsigned-16>>
      end)
    )
  end

  defp encode_column_values(vals, :u8) do
    IO.iodata_to_binary(
      Enum.map(vals, fn
        nil -> <<0>>
        v -> <<1, v::little-unsigned-8>>
      end)
    )
  end

  defp encode_column_values(vals, :bool) do
    IO.iodata_to_binary(
      Enum.map(vals, fn
        nil -> <<0>>
        true -> <<1, 1>>
        false -> <<1, 0>>
      end)
    )
  end

  defp encode_column_values(vals, type) when type in [:utf8, :binary] do
    IO.iodata_to_binary(
      Enum.map(vals, fn
        nil -> <<0>>
        b -> <<1, byte_size(b)::little-unsigned-32, b::binary>>
      end)
    )
  end

  defp summarize(samples) do
    sorted = Enum.sort(samples)
    n = length(sorted)
    med = median(sorted)
    abs_deviations = samples |> Enum.map(&abs(&1 - med)) |> Enum.sort()

    %{
      sample_count: n,
      median_us: Float.round(med, 2),
      median_absolute_deviation_us: Float.round(median(abs_deviations), 2),
      p95_us: if(n >= 100, do: Enum.at(sorted, ceil(0.95 * n) - 1)),
      p99_us: if(n >= 1_000, do: Enum.at(sorted, ceil(0.99 * n) - 1)),
      min_us: hd(sorted),
      max_us: List.last(sorted),
      samples_us: samples
    }
  end

  defp median(sorted) do
    n = length(sorted)
    (Enum.at(sorted, div(n - 1, 2)) + Enum.at(sorted, div(n, 2))) / 2
  end

  defp ratio(num, den) when den > 0.0, do: Float.round(num / den, 3)
  defp ratio(_, _), do: nil

  defp sha256_file(path) do
    File.stream!(path, 65_536)
    |> Enum.reduce(:crypto.hash_init(:sha256), &:crypto.hash_update(&2, &1))
    |> :crypto.hash_final()
    |> Base.encode16(case: :lower)
  end

  defp collect_provenance do
    git_sha = cmd_out("git", ["rev-parse", "HEAD"])
    diff_out = cmd_out("git", ["diff", "HEAD"])
    dirty_hash = :crypto.hash(:sha256, diff_out) |> Base.encode16(case: :lower)
    nif_path = Application.app_dir(:vortex, "priv/native/vortex_nif.so")
    nif_size = if File.exists?(nif_path), do: File.stat!(nif_path).size, else: 0
    nif_sha = if File.exists?(nif_path), do: sha256_file(nif_path), else: "missing"

    cpu_model =
      case File.read("/proc/cpuinfo") do
        {:ok, info} ->
          case Regex.run(~r/model name\s*:\s*(.+)/, info) do
            [_, name] -> String.trim(name)
            _ -> "unknown"
          end

        _ ->
          "unknown"
      end

    %{
      source_sha: git_sha,
      dirty_diff_sha256: if(diff_out == "", do: "clean", else: dirty_hash),
      mix_lock_sha256: sha256_file("mix.lock"),
      cargo_lock_sha256: sha256_file("native/vortex_nif/Cargo.lock"),
      loaded_nif_path: nif_path,
      loaded_nif_bytes: nif_size,
      loaded_nif_sha256: nif_sha,
      mix_env: Mix.env(),
      elixir: System.version(),
      otp: System.otp_release(),
      rustc: cmd_out("rustc", ["--version"]),
      cpu: cpu_model,
      schedulers_online: System.schedulers_online(),
      native_worker_threads: Vortex.Runtime.stats().worker_threads,
      dirty_cpu_schedulers_online: :erlang.system_info(:dirty_cpu_schedulers_online),
      erl_flags: System.get_env("ERL_FLAGS"),
      rustflags: System.get_env("RUSTFLAGS"),
      native_mode: System.get_env("VORTEX_NATIVE_MODE"),
      cpu_max: cmd_out("cat", ["/sys/fs/cgroup/cpu.max"]),
      memory_max: cmd_out("cat", ["/sys/fs/cgroup/memory.max"]),
      harness_sha256: sha256_file("bench/abcd.exs"),
      rust_harness_sha256: sha256_file("native/vortex_nif/examples/bench_abcd.rs")
    }
  end

  defp cmd_out(cmd, args) do
    case System.cmd(cmd, args, stderr_to_stdout: true) do
      {out, 0} -> String.trim(out)
      _ -> "unknown"
    end
  end

  defp print_table(cases) do
    IO.puts(
      "\nCase                  |   Rows | A (ms) | A_b (ms) | B (ms) | C (ms) | D (ms) | B/A   | C/B   | C/A thr"
    )

    IO.puts(
      "----------------------+--------+--------+----------+--------+--------+--------+-------+-------+--------"
    )

    for c <- cases do
      fmt = fn
        nil -> "     n/a"
        v -> String.pad_leading("#{Float.round(v / 1000.0, 2)}", 6)
      end

      ab_s =
        if c.layer_a_bounded,
          do: String.pad_leading("#{Float.round(c.layer_a_bounded.median_us / 1000.0, 2)}", 8),
          else: "     n/a"

      d_s = if c.layer_d, do: fmt.(c.layer_d.median_us), else: "   n/a"

      IO.puts(
        String.pad_trailing(c.name, 21) <>
          " | " <>
          String.pad_leading("#{c.rows}", 6) <>
          " | " <>
          fmt.(c.layer_a.median_us) <>
          " | " <>
          ab_s <>
          " | " <>
          fmt.(c.layer_b.median_us) <>
          " | " <>
          fmt.(c.layer_c.median_us) <>
          " | " <>
          d_s <>
          " | " <>
          String.pad_leading("#{c.ratios.b_over_a_latency}", 5) <>
          " | " <>
          String.pad_leading("#{c.ratios.c_over_b_latency}", 5) <>
          " | " <>
          String.pad_leading("#{Float.round(c.ratios.c_vs_a_throughput * 100, 1)}%", 7)
      )
    end
  end

  defp render_markdown(report) do
    p = report.provenance
    d = report.dataset
    m = report.microbenchmarks

    header = [
      "# Vortex Four-Layer (A/B/C/D) Benchmark Report",
      "",
      "- **Source SHA**: `#{p.source_sha}` (diff: `#{String.slice(p.dirty_diff_sha256, 0, 12)}`)",
      "- **Loaded NIF**: `#{p.loaded_nif_bytes}` bytes, sha256 `#{String.slice(p.loaded_nif_sha256, 0, 16)}...` (`MIX_ENV=#{p.mix_env}`)",
      "- **Lockfiles**: `mix.lock` `#{String.slice(p.mix_lock_sha256, 0, 12)}`, `Cargo.lock` `#{String.slice(p.cargo_lock_sha256, 0, 12)}`",
      "- **Host / Toolchain**: #{p.cpu} (#{p.schedulers_online} schedulers, #{p.native_worker_threads} native workers in every layer), Elixir #{p.elixir} / OTP #{p.otp}, #{p.rustc}",
      "- **Dataset**: #{d.rows} rows, seed #{d.seed}, #{d.file_bytes} bytes, sha256 `#{String.slice(d.file_sha256, 0, 16)}...`, edition `#{d.edition}`",
      "",
      "## Execution layers",
      "",
      "- **A**: Minimal upstream Vortex with semantically matched queries/takes (warm open handle).",
      "- **A_bounded**: Upstream scan stream + shared `engine::collect_bounded` ablation (default `max_splits_in_flight`).",
      "- **A_decoded**: Upstream take that also decodes the selected rows on the workers. A returns lazy filters that keep whole chunks in memory; B and C return decoded rows when that saves memory.",
      "- **B**: Standalone Rust calling the exact production binding engine (`engine::*`, `Selection`) used by C.",
      "- **C**: Public Elixir API returning an opaque native `Vortex.Array` handle (or count integer).",
      "- **D**: Same public Elixir call plus `Array.to_columns/2` BEAM materialization.",
      "",
      "All results verified identical across A, B, and C using a full canonical SHA-256 digest (`VTXDIGEST1`) over schema, order, nullability, and every selected column.",
      "",
      "## Query & Take Results (medians in ms)",
      "",
      "| Case | Rows | A (ms) | A_bounded (ms) | A_decoded (ms) | B (ms) | C (ms) | D (ms) | B/A lat | C/B lat | C/A throughput | C−B (us) | C faults/call |",
      "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    ]

    rows =
      for c <- report.cases do
        f = fn v -> Float.round(v / 1000.0, 2) end
        ab = if c.layer_a_bounded, do: "#{f.(c.layer_a_bounded.median_us)}", else: "n/a"
        ad = if c.layer_a_decoded, do: "#{f.(c.layer_a_decoded.median_us)}", else: "n/a"
        dm = if c.layer_d, do: "#{f.(c.layer_d.median_us)}", else: "n/a"

        "| `#{c.name}` | #{c.rows} | #{f.(c.layer_a.median_us)} | #{ab} | #{ad} | #{f.(c.layer_b.median_us)} | #{f.(c.layer_c.median_us)} | #{dm} | #{c.ratios.b_over_a_latency}x | #{c.ratios.c_over_b_latency}x | #{Float.round(c.ratios.c_vs_a_throughput * 100, 1)}% | #{c.deltas_us.c_minus_b} | #{c.layer_c_minor_faults_per_call || "n/a"} |"
      end

    micro_lines = [
      "",
      "## Fixed-Overhead Microbenchmarks (medians in us)",
      "",
      "| Operation | Median (us) | p95 (us) | Min (us) | Max (us) |",
      "| --- | ---: | ---: | ---: | ---: |",
      "| Rust cold open (A) | #{m.rust_cold_open_a.median_us} | #{m.rust_cold_open_a.p95_us} | #{m.rust_cold_open_a.min_us} | #{m.rust_cold_open_a.max_us} |",
      "| Elixir cold open + close (C) | #{m.elixir_cold_open_c.median_us} | #{m.elixir_cold_open_c.p95_us} | #{m.elixir_cold_open_c.min_us} | #{m.elixir_cold_open_c.max_us} |",
      "| Empty/constant NIF (`active_jobs`) | #{m.elixir_active_jobs_nif.median_us} | #{m.elixir_active_jobs_nif.p95_us} | #{m.elixir_active_jobs_nif.min_us} | #{m.elixir_active_jobs_nif.max_us} |",
      "| Resource metadata (`array_info`) | #{m.elixir_array_info_nif.median_us} | #{m.elixir_array_info_nif.p95_us} | #{m.elixir_array_info_nif.min_us} | #{m.elixir_array_info_nif.max_us} |",
      "| Plan compilation (`Scan.compile`) | #{m.elixir_scan_compile_nif.median_us} | #{m.elixir_scan_compile_nif.p95_us} | #{m.elixir_scan_compile_nif.min_us} | #{m.elixir_scan_compile_nif.max_us} |",
      "| Direct NIF + Tokio round-trip (no Task.Supervisor) | #{m.elixir_direct_nif_tokio_roundtrip.median_us} | #{m.elixir_direct_nif_tokio_roundtrip.p95_us} | #{m.elixir_direct_nif_tokio_roundtrip.min_us} | #{m.elixir_direct_nif_tokio_roundtrip.max_us} |",
      "| Full `Request.call` round-trip (with Task.Supervisor) | #{m.elixir_request_call_roundtrip.median_us} | #{m.elixir_request_call_roundtrip.p95_us} | #{m.elixir_request_call_roundtrip.min_us} | #{m.elixir_request_call_roundtrip.max_us} |",
      ""
    ]

    Enum.join(header ++ rows ++ micro_lines, "\n")
  end
end

VortexBenchABCD.run(VortexBenchABCD.parse_args(System.argv()))
