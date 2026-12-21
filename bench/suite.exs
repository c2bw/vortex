# Qualification benchmark suite.
#
# Run on an optimized release build:
#   MIX_ENV=prod mix run bench/suite.exs
#
# Environment overrides:
#   VORTEX_BENCH_ROWS (default 1000000)
#   VORTEX_BENCH_SAMPLES (default 10)
#   VORTEX_BENCH_SEED (default 20261220)

alias Vortex.{Array, Runtime, Scan, Writer}
import Vortex.Expr

rows = String.to_integer(System.get_env("VORTEX_BENCH_ROWS", "1000000"))
samples = String.to_integer(System.get_env("VORTEX_BENCH_SAMPLES", "10"))
seed = String.to_integer(System.get_env("VORTEX_BENCH_SEED", "20261220"))

schema = [
  {"id", :u64},
  {"ts_sorted", :i64},
  {"ts_shuffled", :i64},
  {"status", :u16},
  {"duration_ms", {:nullable, :u32}},
  {"payload", :utf8},
  {"noise", :u64}
]

percentile = fn sorted, pct ->
  idx = round((length(sorted) - 1) * pct / 100.0)
  Enum.at(sorted, min(idx, length(sorted) - 1)) * 1.0
end

median = fn sorted ->
  mid = div(length(sorted), 2)

  if rem(length(sorted), 2) == 0 do
    (Enum.at(sorted, mid - 1) + Enum.at(sorted, mid)) / 2.0
  else
    Enum.at(sorted, mid) * 1.0
  end
end

rss_bytes = fn ->
  with {:ok, status} <- File.read("/proc/self/status"),
       [_, val] <- Regex.run(~r/^VmRSS:\s+(\d+) kB$/m, status) do
    String.to_integer(val) * 1024
  else
    _ -> nil
  end
end

dir = Path.join(System.tmp_dir!(), "vortex-k4-#{System.unique_integer([:positive])}")
File.mkdir_p!(dir)

try do
  # Build deterministic batches once (seed-controlled LCG for noise and shuffled timestamps).
  payload_pool = for i <- 0..15, do: "service-region-zone-#{i}-" <> String.duplicate("a", 32)
  pool_tuple = List.to_tuple(payload_pool)
  pool_len = tuple_size(pool_tuple)

  make_batches = fn ->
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
        schema: schema
      )
    end)
  end

  # Pre-build batches in memory so write timing measures encoding + file I/O cleanly.
  IO.puts("Preparing #{rows}-row benchmark dataset (seed=#{seed})...")
  prebuilt = Enum.to_list(make_batches.())

  # 1. Write benchmarks across compression settings
  write_results =
    for compression <- [:default, :compact, :none] do
      path = Path.join(dir, "bench-#{compression}.vortex")

      {us, {:ok, summary}} =
        :timer.tc(fn ->
          Writer.write_stream(path, prebuilt,
            schema: schema,
            compression: compression,
            chunk_rows: 8192,
            durability: :none
          )
        end)

      %{
        compression: compression,
        edition: summary.edition,
        rows: summary.rows,
        file_bytes: summary.bytes,
        write_us: us,
        rows_per_sec: Float.round(summary.rows * 1_000_000 / max(us, 1), 1)
      }
    end

  default_path = Path.join(dir, "bench-default.vortex")

  # Deterministic unique sorted indices for take benchmarks (10, 1000, 100000)
  :rand.seed(:exsss, {seed, 11, 22})

  take_sets =
    for count <- [10, 1_000, 100_000], into: %{} do
      step = max(div(rows, count), 1)
      indices = Enum.take(for(i <- 0..(count - 1), do: rem(i * step + :rand.uniform(step) - 1, rows)), count)
      {"take_#{count}", Enum.uniq(indices) |> Enum.sort()}
    end

  indices_path = Path.join(dir, "take_indices.txt")

  indices_text =
    Enum.map_join(["take_10", "take_1000", "take_100000"], "\n", fn label ->
      "#{label}:" <> Enum.map_join(Map.fetch!(take_sets, label), ",", &Integer.to_string/1)
    end)

  File.write!(indices_path, indices_text <> "\n")

  # 2. Native Rust baseline on the exact same file and index sets
  IO.puts("Running native Rust Vortex baseline...")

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
        "bench_rust",
        "--",
        default_path,
        "#{samples}",
        indices_path
      ],
      stderr_to_stdout: false
    )

  rust_cases = Jason.decode!(rust_out)["cases"] |> Map.new(&{&1["name"], &1})

  # 3. Elixir native-batch and materialized benchmarks on the exact same file
  IO.puts("Running Elixir native-batch and materialized benchmarks...")

  elixir_cases =
    Vortex.with_file!(default_path, fn file ->
      sum_ids_from_array = fn array ->
        array
        |> Array.child!("id")
        |> Array.to_list!(max_rows: rows, max_bytes: 512 * 1024 * 1024)
        |> Enum.sum()
      end

      measure = fn name, iters, run_native, run_materialize ->
        # Warm-up & correctness check against Rust oracle
        warm = run_native.()
        {actual_rows, actual_sum} =
          case warm do
            n when is_integer(n) -> {n, 0}
            %Array{} = arr -> {Array.length(arr), sum_ids_from_array.(arr)}
          end

        rust = Map.fetch!(rust_cases, name)

        if rust["rows"] != actual_rows or rust["id_sum"] != actual_sum do
          raise "correctness mismatch on #{name}: rust=#{inspect({rust["rows"], rust["id_sum"]})} elixir=#{inspect({actual_rows, actual_sum})}"
        end

        native_timings =
          for _ <- 1..iters do
            {us, out} = :timer.tc(run_native)

            case out do
              n when is_integer(n) -> ^actual_rows = n
              %Array{} = arr -> ^actual_rows = Array.length(arr)
            end

            us
          end

        mat_timings =
          if run_materialize do
            _ = run_materialize.()

            for _ <- 1..samples do
              {us, _} = :timer.tc(run_materialize)
              us
            end
          else
            nil
          end

        sorted_native = Enum.sort(native_timings)
        sorted_mat = mat_timings && Enum.sort(mat_timings)

        rust_med = rust["median_us"]
        elixir_med = median.(sorted_native)

        %{
          name: name,
          rows: actual_rows,
          id_sum: actual_sum,
          iters: iters,
          rust_median_us: rust_med,
          rust_p95_us: rust["p95_us"],
          elixir_native_median_us: elixir_med,
          elixir_native_p95_us: percentile.(sorted_native, 95.0),
          elixir_native_samples_us: native_timings,
          elixir_vs_rust_ratio: Float.round(rust_med / max(elixir_med, 1.0), 3),
          elixir_materialized_median_us: sorted_mat && median.(sorted_mat),
          elixir_materialized_samples_us: mat_timings
        }
      end

      collect_opts = [max_rows: rows, max_bytes: 512 * 1024 * 1024]
      col_opts = [max_rows: rows, max_bytes: 512 * 1024 * 1024]

      plans = [
        {"full_scan", Vortex.scan(file), samples, false},
        {"proj_2col", file |> Vortex.scan() |> Vortex.select(["id", "duration_ms"]), samples, true},
        {"select_0_1pct",
         file
         |> Vortex.scan()
         |> Vortex.filter(eq(col("status"), lit(599, :u16)))
         |> Vortex.select(["id", "duration_ms"]), samples, true},
        {"select_1pct",
         file
         |> Vortex.scan()
         |> Vortex.filter(gte(col("status"), lit(500, :u16)))
         |> Vortex.select(["id", "duration_ms"]), max(samples, 100), true},
        {"select_50pct",
         file
         |> Vortex.scan()
         |> Vortex.filter(gte(col("status"), lit(300, :u16)))
         |> Vortex.select(["id", "duration_ms"]), samples, true}
      ]

      scan_results =
        for {name, plan, iters, materialize?} <- plans do
          mat_fn =
            if materialize? do
              fn -> plan |> Vortex.collect!(collect_opts) |> Array.to_columns!(col_opts) end
            end

          measure.(name, iters, fn -> Vortex.collect!(plan, collect_opts) end, mat_fn)
        end

      count_plan = file |> Vortex.scan() |> Vortex.filter(gte(col("status"), lit(500, :u16)))

      count_result =
        measure.("count_1pct", samples, fn -> elem(Vortex.count(count_plan), 1) end, nil)

      take_results =
        for label <- ["take_10", "take_1000", "take_100000"] do
          indices = Map.fetch!(take_sets, label)

          measure.(
            label,
            samples,
            fn -> elem(Vortex.take(file, indices, collect_opts), 1) end,
            fn ->
              {:ok, arr} = Vortex.take(file, indices, collect_opts)
              Array.to_columns!(arr, col_opts)
            end
          )
        end

      scan_results ++ [count_result] ++ take_results
    end)

  # 4. Concurrency sweep: 1, 4, 16 consumers + early halt + stalled sink + 10ms heartbeat jitter
  IO.puts("Running concurrency sweep (1, 4, 16 consumers)...")

  heartbeat_loop = fn loop, parent, expected, acc ->
    receive do
      :stop -> send(parent, {:lateness, acc})
    after
      10 ->
        now = System.monotonic_time(:millisecond)
        loop.(loop, parent, now, [max(now - expected - 10, 0) | acc])
    end
  end

  concurrency_results =
    Vortex.with_file!(default_path, fn file ->
      plan =
        file
        |> Vortex.scan()
        |> Vortex.filter(gte(col("status"), lit(500, :u16)))
        |> Vortex.select(["id", "duration_ms"])

      expected_1pct = div(rows - 1, 1000) * 10 + min(rem(rows - 1, 1000) + 1, 10)

      for consumers <- [1, 4, 16] do
        parent = self()

        hb =
          spawn_link(fn ->
            heartbeat_loop.(heartbeat_loop, parent, System.monotonic_time(:millisecond), [])
          end)

        t0 = System.monotonic_time(:microsecond)

        tasks =
          for _ <- 1..consumers do
            Task.async(fn ->
              s0 = System.monotonic_time(:microsecond)

              {ttfb, count} =
                plan
                |> Vortex.stream!(batch_size: 8192, prefetch: 0)
                |> Enum.reduce({nil, 0}, fn batch, {first_us, acc} ->
                  first = first_us || System.monotonic_time(:microsecond) - s0
                  {first, acc + Array.length(batch)}
                end)

              ^expected_1pct = count
              ttfb
            end)
          end

        ttfbs = Task.await_many(tasks, 60_000)
        total_us = System.monotonic_time(:microsecond) - t0
        send(hb, :stop)
        lateness = receive do {:lateness, xs} -> Enum.sort(xs) after 5_000 -> [] end
        hb_p99 = if lateness == [], do: 0, else: Enum.at(lateness, div(length(lateness) * 99, 100))
        hb_max = List.last(lateness) || 0

        max_mb =
          Process.list()
          |> Enum.reduce(0, fn pid, acc ->
            case Process.info(pid, :message_queue_len) do
              {:message_queue_len, n} when n > acc -> n
              _ -> acc
            end
          end)

        %{
          consumers: consumers,
          total_us: total_us,
          median_ttfb_us: median.(Enum.sort(ttfbs)),
          heartbeat_samples: length(lateness),
          heartbeat_p99_ms: hb_p99,
          heartbeat_max_ms: hb_max,
          rss_bytes: rss_bytes.(),
          beam_total_bytes: :erlang.memory(:total),
          max_mailbox_len: max_mb,
          active_jobs_after: Runtime.stats().active_jobs
        }
      end
    end)

  # Early halt at 1 batch + stalled sink check
  edge_results =
    Vortex.with_file!(default_path, fn file ->
      plan = file |> Vortex.scan() |> Vortex.select(["id", "duration_ms"])

      {halt_us, [first]} =
        :timer.tc(fn -> plan |> Vortex.stream!(batch_size: 1024, prefetch: 0) |> Enum.take(1) end)

      # Deliberately stalled sink: sleeps 30ms per batch for 3 batches with prefetch 0, then halts
      {stalled_us, stalled_batches} =
        :timer.tc(fn ->
          plan
          |> Vortex.stream!(batch_size: 1024, prefetch: 0)
          |> Stream.each(fn _ -> Process.sleep(30) end)
          |> Enum.take(3)
        end)

      %{
        early_halt_1_batch_us: halt_us,
        early_halt_rows: Array.length(first),
        stalled_sink_3_batches_us: stalled_us,
        stalled_sink_batches: length(stalled_batches),
        active_jobs_after: Runtime.stats().active_jobs
      }
    end)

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

  report = %{
    generated_at: DateTime.utc_now() |> DateTime.to_iso8601(),
    cache_state: "local_warm",
    mix_env: Mix.env(),
    seed: seed,
    rows: rows,
    samples: samples,
    environment: %{
      os: :os.type() |> Tuple.to_list(),
      cpu: cpu_model,
      cores: System.schedulers_online(),
      elixir: System.version(),
      otp: System.otp_release(),
      vortex_pin: "0.97.0",
      arrow_pin: "60.2.0",
      duckdb_available: false
    },
    writes: write_results,
    queries: elixir_cases,
    concurrency: concurrency_results,
    stream_edges: edge_results
  }

  File.mkdir_p!("bench/results")
  json_path = "bench/results/qualification-linux-x86_64.json"
  File.write!(json_path, Jason.encode!(report, pretty: true) <> "\n")

  # Write Markdown summary
  md_lines = [
    "# Vortex 0.1.0 Qualification Benchmark Summary",
    "",
    "- **Environment**: Linux x86-64, #{cpu_model} (#{System.schedulers_online()} cores), Elixir #{System.version()} / OTP #{System.otp_release()}, release NIF (`MIX_ENV=prod`), Vortex 0.97.0 / Arrow 60.2.0",
    "- **Dataset**: #{rows} rows, seed #{seed}, 7 columns (`id: u64`, `ts_sorted: i64`, `ts_shuffled: i64`, `status: u16`, `duration_ms: nullable u32`, `payload: utf8`, `noise: u64`), local warm cache",
    "- **External engines**: DuckDB not installed in this environment; Explorer adapter verified separately in `scripts/consumers.sh`.",
    "",
    "## Writes",
    "",
    "| Compression | Edition | File size (bytes) | Write time (ms) | Throughput (rows/s) |",
    "| --- | --- | ---: | ---: | ---: |"
    |
      Enum.map(write_results, fn w ->
        "| `#{w.compression}` | `#{w.edition}` | #{w.file_bytes} | #{Float.round(w.write_us / 1000, 1)} | #{w.rows_per_sec} |"
      end)
  ] ++
    [
      "",
      "## Queries (verified identical row counts and ID sums vs Rust)",
      "",
      "| Operation | Rows | Rust median (ms) | Elixir native median (ms) | Elixir/Rust ratio | Elixir materialized median (ms) |",
      "| --- | ---: | ---: | ---: | ---: | ---: |"
      |
        Enum.map(elixir_cases, fn q ->
          mat =
            if q.elixir_materialized_median_us,
              do: "#{Float.round(q.elixir_materialized_median_us / 1000, 2)}",
              else: "n/a"

          "| `#{q.name}` | #{q.rows} | #{Float.round(q.rust_median_us / 1000, 2)} | #{Float.round(q.elixir_native_median_us / 1000, 2)} | #{q.elixir_vs_rust_ratio} | #{mat} |"
        end)
    ] ++
    [
      "",
      "## Concurrency (1% selective streaming scan)",
      "",
      "| Consumers | Total (ms) | Median TTFB (ms) | Heartbeat p99 (ms) | Heartbeat max (ms) | RSS (MiB) | Max mailbox | Active jobs after |",
      "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
      |
        Enum.map(concurrency_results, fn c ->
          rss_mib = if c.rss_bytes, do: Float.round(c.rss_bytes / 1_048_576, 1), else: "n/a"

          "| #{c.consumers} | #{Float.round(c.total_us / 1000, 2)} | #{Float.round(c.median_ttfb_us / 1000, 2)} | #{c.heartbeat_p99_ms} | #{c.heartbeat_max_ms} | #{rss_mib} | #{c.max_mailbox_len} | #{c.active_jobs_after} |"
        end)
    ] ++
    [
      "",
      "## Stream edge cases",
      "",
      "- Early halt at 1 batch (1,024 rows): #{Float.round(edge_results.early_halt_1_batch_us / 1000, 2)} ms, active jobs after = #{edge_results.active_jobs_after}",
      "- Deliberately stalled sink (3 batches × 30 ms sleep): #{Float.round(edge_results.stalled_sink_3_batches_us / 1000, 2)} ms, active jobs after = #{edge_results.active_jobs_after}",
      ""
    ]

  File.write!("bench/results/SUMMARY.md", Enum.join(md_lines, "\n"))
  IO.puts("Wrote #{json_path} and bench/results/SUMMARY.md")
after
  File.rm_rf!(dir)
end
