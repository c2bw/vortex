# Linux. Run in isolation:
# MIX_ENV=prod mix run --no-compile scripts/rss_plateau.exs [output_json]
Code.require_file("qualification.exs", __DIR__)

defmodule VortexRssPlateau do
  alias Vortex.{Array, Writer}
  alias VortexQualification, as: Qualification

  @fixed [{"id", :u64}, {"status", :u16}, {"duration_ms", :u32}]
  @nested @fixed ++ [{"payload", {:nullable, :utf8}}, {"nested", {:list, {:nullable, :i32}}}]
  @batch_rows 8192
  @drain_resources ~w(active_jobs files arrays plans cursors writers jobs stages pending_cleanup prefetch_workers)a
  @baseline_samples 8
  @sample_ms 250
  @default_settle_ms 10_000

  def write_fixture(path, rows, shape) do
    schema = if shape == "fixed", do: @fixed, else: @nested

    batches =
      0..(rows - 1)
      |> Stream.chunk_every(@batch_rows)
      |> Stream.map(fn ids ->
        fixed = [
          {"id", ids},
          {"status", Enum.map(ids, &if(rem(&1, 100) == 0, do: 503, else: 200))},
          {"duration_ms", Enum.map(ids, &rem(&1, 10_000))}
        ]

        columns =
          if shape == "nested" do
            fixed ++
              [
                {"payload",
                 Enum.map(ids, fn i ->
                   if rem(i, 7) != 0, do: String.duplicate("λ", rem(i, 32))
                 end)},
                {"nested",
                 Enum.map(ids, fn i -> if rem(i, 11) == 0, do: [], else: [nil, rem(i, 127)] end)}
              ]
          else
            fixed
          end

        Array.from_columns!(columns, schema: schema)
      end)

    {:ok, summary} =
      Writer.write_stream(path, batches,
        schema: schema,
        chunk_rows: @batch_rows,
        chunk_bytes: 1_048_576,
        durability: :none
      )

    summary.bytes
  end

  def measure(warmup, path, rows, sink_ms, duration_ms, settle_ms) do
    counters = :atomics.new(2, [])
    scan(warmup, 131_072, sink_ms, counters)
    for pid <- Process.list(), do: :erlang.garbage_collect(pid)
    if settle_ms > 0, do: Process.sleep(settle_ms)
    started = Qualification.monotonic_ms()
    baseline = for _ <- 1..@baseline_samples, do: pause_and_sample(:baseline, started, counters)
    :atomics.put(counters, 1, 0)
    first = scan_with_samples(path, rows, sink_ms, 0, :first_scan, started, counters)
    steady_started = Qualification.monotonic_ms()
    steady = scan_with_samples(path, rows, sink_ms, duration_ms, :steady_scans, started, counters)
    steady_elapsed = Qualification.monotonic_ms() - steady_started

    draining =
      for _ <- 1..4 do
        for pid <- Process.list(), do: :erlang.garbage_collect(pid)
        pause_and_sample(:draining, started, counters)
      end

    cooldown = for _ <- 1..4, do: pause_and_sample(:cooldown, started, counters)
    baseline_rss = Enum.map(baseline, & &1.rss_bytes)
    steady_rss = Enum.map(steady, & &1.rss_bytes)
    baseline_median = Qualification.median(baseline_rss)
    steady_median = Qualification.median(steady_rss)
    after_drain = List.last(cooldown)
    all = baseline ++ first ++ steady ++ draining ++ cooldown

    %{
      rows: rows,
      completed_rows: :atomics.get(counters, 1),
      steady_elapsed_ms: steady_elapsed,
      steady_samples: length(steady),
      baseline_rss_bytes: baseline_median,
      baseline_range_bytes: Enum.max(baseline_rss) - Enum.min(baseline_rss),
      steady_rss_bytes: steady_median,
      steady_rss_range_bytes: [Enum.min(steady_rss), Enum.max(steady_rss)],
      incremental_steady_rss_bytes: steady_median - baseline_median,
      peak_rss_bytes: Enum.max(Enum.map(all, & &1.rss_bytes)),
      peak_shift_from_baseline_bytes: Enum.max(Enum.map(all, & &1.rss_bytes)) - baseline_median,
      slope_bytes_per_second: Qualification.rss_slope(steady),
      after_drain: after_drain,
      drained:
        Enum.all?(@drain_resources, &(after_drain.runtime[&1] <= List.last(baseline).runtime[&1])) and
          after_drain.open_fds <= List.last(baseline).open_fds,
      samples: all
    }
  end

  defp pause_and_sample(phase, start, counters) do
    Process.sleep(@sample_ms)
    sample(phase, start, counters)
  end

  defp sample(phase, start, counters) do
    Map.merge(Qualification.memory(), %{
      phase: phase,
      elapsed_ms: Qualification.monotonic_ms() - start,
      completed_rows: :atomics.get(counters, 1),
      retained_batches: :atomics.get(counters, 2)
    })
  end

  defp scan_with_samples(path, rows, sink_ms, duration, phase, start, counters) do
    deadline = Qualification.monotonic_ms() + duration
    task = Task.async(fn -> scan_until(path, rows, sink_ms, deadline, counters) end)
    collect(task, phase, start, counters, [])
  end

  defp collect(task, phase, start, counters, acc) do
    case Task.yield(task, @sample_ms) do
      nil -> collect(task, phase, start, counters, [sample(phase, start, counters) | acc])
      {:ok, :ok} -> Enum.reverse([sample(phase, start, counters) | acc])
      {:exit, reason} -> exit(reason)
    end
  end

  defp scan_until(path, rows, sink_ms, deadline, counters) do
    scan(path, rows, sink_ms, counters)

    if Qualification.monotonic_ms() < deadline do
      scan_until(path, rows, sink_ms, deadline, counters)
    end

    :ok
  end

  defp scan(path, rows, sink_ms, counters) do
    ^rows =
      Vortex.with_file!(path, fn file ->
        file
        |> Vortex.scan()
        |> Vortex.stream!(batch_size: @batch_rows, prefetch: 0)
        |> Enum.reduce(0, fn batch, count ->
          :atomics.put(counters, 2, 1)
          if sink_ms > 0, do: Process.sleep(sink_ms)
          n = Array.length(batch)
          :atomics.add(counters, 1, n)
          :atomics.put(counters, 2, 0)
          count + n
        end)
      end)
  end

  def study(output, dir, sizes, repeats, duration_ms, settle_ms) do
    provenance = Qualification.provenance()

    report = %{
      status: :running,
      generated_at: DateTime.utc_now(),
      provenance: provenance,
      harness_sha256: Qualification.sha256_file("scripts/rss_plateau.exs"),
      protocol: %{
        sizes: sizes,
        repeats: repeats,
        steady_duration_ms: duration_ms,
        settle_ms: settle_ms,
        warmup_rows: 131_072,
        batch_size: @batch_rows,
        prefetch: 0,
        sample_interval_ms: @sample_ms,
        retention: "one native batch, no application cache",
        baseline_noise_floor:
          "max(1 MiB, maximum baseline sample range, median absolute trial deviation)",
        investigation_threshold_pct: 25
      },
      historical: %{
        path: "bench/results/rss-plateau-linux-x86_64.json",
        state: :unverified,
        incremental_bytes: [28_102_656, 44_687_360],
        sample_counts: [2, 16],
        elapsed_ms: [38, 145]
      }
    }

    Qualification.write_json(output, Map.put(report, :trials, []))

    trials =
      Enum.reduce(["fixed", "nested"], [], fn shape, all ->
        warmup = Path.join(dir, "#{shape}-warmup.vortex")
        write_fixture(warmup, 131_072, shape)

        fixtures =
          Map.new(sizes, fn rows ->
            path = Path.join(dir, "#{shape}-#{rows}.vortex")
            IO.puts("Generating #{shape} fixture with #{rows} rows")
            {rows, {path, write_fixture(path, rows, shape)}}
          end)

        all =
          for {sink, delay} <- [fast: 0, slow: 2],
              repeat <- 1..repeats,
              rows <- rotate(sizes, repeat - 1),
              reduce: all do
            acc ->
              {path, bytes} = Map.fetch!(fixtures, rows)
              IO.puts("Measuring #{shape} #{sink} #{rows} rows, trial #{repeat}/#{repeats}")
              summary = child(warmup, path, rows, delay, duration_ms, settle_ms)

              trial =
                Map.merge(summary, %{shape: shape, sink: sink, repeat: repeat, file_bytes: bytes})

              all = [trial | acc]
              Qualification.write_json(output, Map.put(report, :trials, Enum.reverse(all)))
              all
          end

        Enum.each(fixtures, fn {_rows, {path, _bytes}} -> File.rm!(path) end)
        File.rm!(warmup)
        all
      end)
      |> Enum.reverse()

    profiles =
      for {{shape, sink}, group} <- Enum.group_by(trials, &{&1.shape, &1.sink}) |> Enum.sort() do
        cohorts =
          Map.new(Enum.group_by(group, & &1["rows"]), fn {rows, series} ->
            {rows, cohort(series)}
          end)

        comparisons =
          for [small, large] <- Enum.chunk_every(sizes, 2, 1, :discard),
              do: compare(cohorts[small], cohorts[large], small, large, repeats, duration_ms)

        %{shape: shape, sink: sink, cohorts: cohorts, comparisons: comparisons}
      end

    statuses = for profile <- profiles, comparison <- profile.comparisons, do: comparison.status
    complete_sizes = sizes == [1_000_000, 10_000_000, 100_000_000]

    status =
      cond do
        :fail in statuses -> :fail
        complete_sizes and statuses != [] and Enum.all?(statuses, &(&1 == :pass)) -> :pass
        true -> :unverified
      end

    Qualification.write_json(
      output,
      Map.merge(report, %{trials: trials, profiles: profiles, status: status})
    )

    IO.puts("RSS study #{status}, see #{output}")

    if status == :fail,
      do: raise("RSS study observed a drain failure or exceeded the incremental growth threshold")
  end

  defp child(warmup, path, rows, delay, duration_ms, settle_ms) do
    args = [
      "run",
      "--no-compile",
      __ENV__.file,
      "--measure",
      warmup,
      path,
      to_string(rows),
      to_string(delay),
      to_string(duration_ms),
      to_string(settle_ms)
    ]

    case System.cmd("mix", args, env: [{"MIX_ENV", to_string(Mix.env())}], stderr_to_stdout: true) do
      {output, 0} ->
        [_, json] = Regex.run(~r/^RSS_JSON:(.+)$/m, output)
        Jason.decode!(json)

      {output, status} ->
        raise "measurement VM exited #{status}: #{output}"
    end
  end

  defp rotate(values, offset) do
    {head, tail} = Enum.split(values, rem(offset, length(values)))
    tail ++ head
  end

  defp cohort(trials) do
    increments = Enum.map(trials, & &1["incremental_steady_rss_bytes"])
    median = Qualification.median(increments)

    %{
      trial_count: length(trials),
      baseline_noise_bytes: Enum.max(Enum.map(trials, & &1["baseline_range_bytes"])),
      incremental_mad_bytes: Qualification.median(Enum.map(increments, &abs(&1 - median))),
      incremental_steady_rss_bytes: median,
      steady_rss_bytes: Qualification.median(Enum.map(trials, & &1["steady_rss_bytes"])),
      enough_samples:
        Enum.all?(trials, &(&1["steady_samples"] >= 100 and &1["steady_elapsed_ms"] >= 30_000)),
      drained: Enum.all?(trials, & &1["drained"])
    }
  end

  defp compare(small, large, small_rows, large_rows, repeats, duration_ms) do
    noise = max(1_048_576, max(small.baseline_noise_bytes, small.incremental_mad_bytes))
    inc_small = small.incremental_steady_rss_bytes
    inc_large = large.incremental_steady_rss_bytes
    growth = if inc_small > noise, do: 100.0 * (inc_large / inc_small - 1.0)

    {status, reason} =
      cond do
        !small.drained or !large.drained ->
          {:fail, "resources remained after drain"}

        repeats < 5 or duration_ms < 30_000 or !small.enough_samples or !large.enough_samples ->
          {:unverified, "insufficient trials or steady samples"}

        is_nil(growth) ->
          {:unverified, "incremental denominator does not exceed baseline and trial noise"}

        growth > 25 ->
          {:fail, "incremental growth exceeded 25%; investigate allocation and retained buffers"}

        true ->
          {:pass, nil}
      end

    %{
      smaller_rows: small_rows,
      larger_rows: large_rows,
      status: status,
      reason: reason,
      incremental_growth_pct: growth,
      baseline_noise_floor_bytes: noise,
      total_rss_growth_pct: 100.0 * (large.steady_rss_bytes / small.steady_rss_bytes - 1.0)
    }
  end

  def default_settle_ms, do: @default_settle_ms
end

case System.argv() do
  ["--measure", warmup, path, rows, delay, duration, settle] ->
    result =
      VortexRssPlateau.measure(
        warmup,
        path,
        String.to_integer(rows),
        String.to_integer(delay),
        String.to_integer(duration),
        String.to_integer(settle)
      )

    IO.puts("RSS_JSON:" <> Jason.encode!(result))

  args ->
    output = List.first(args) || "bench/results/rss-plateau-final-linux-x86_64.json"

    sizes =
      System.get_env("VORTEX_RSS_SIZES", "1000000,10000000,100000000")
      |> String.split(",")
      |> Enum.map(&String.to_integer/1)

    repeats = String.to_integer(System.get_env("VORTEX_RSS_REPEATS", "5"))
    duration = String.to_integer(System.get_env("VORTEX_RSS_SECONDS", "30")) * 1_000

    settle =
      String.to_integer(
        System.get_env("VORTEX_RSS_SETTLE_MS", to_string(VortexRssPlateau.default_settle_ms()))
      )

    if repeats < 1 or duration < 1 or settle < 0 or sizes != Enum.sort(Enum.uniq(sizes)) or
         Enum.any?(sizes, &(&1 <= 0)),
       do:
         raise(
           ArgumentError,
           "expected positive trials/duration, non-negative settle, and increasing distinct sizes"
         )

    work = System.get_env("VORTEX_RSS_WORK_DIR", System.tmp_dir!())
    dir = Path.join(work, "vortex-rss-#{System.pid()}-#{System.unique_integer([:positive])}")
    File.mkdir!(dir)

    try do
      VortexRssPlateau.study(output, dir, sizes, repeats, duration, settle)
    after
      File.rm_rf!(dir)
    end
end
