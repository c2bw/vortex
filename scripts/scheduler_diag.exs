# M0 Scheduler & Heartbeat Phase Attribution Diagnostic
#
# Runs isolated phase benchmarks and the original end-to-end workload while
# measuring BEAM heartbeat lateness, GC pauses, scheduler wall time, run queues,
# and OS thread breakdown.
#
# Usage:
#   mix run scripts/scheduler_diag.exs [--output path.json] [--min-samples 1000] [--trace-gc]
#     [--phases sort,group]
#
# `cpu_control` leaves the VM idle while other OS processes, one per CPU, use all of them. Lateness
# up to that of the control comes from waiting for a CPU, and not from a blocked scheduler. The
# report gives each phase its p99 above idle, which should stay below 10 ms.

Code.require_file("qualification.exs", __DIR__)

defmodule M0Diag do
  alias Vortex.Array
  alias VortexQualification, as: Qualification

  def parse_args(argv) do
    {opts, args, invalid} =
      OptionParser.parse(argv,
        strict: [
          output: :string,
          min_samples: :integer,
          quick: :boolean,
          trace_gc: :boolean,
          phases: :string
        ]
      )

    min_samples = opts[:min_samples] || if(opts[:quick], do: 200, else: 1_000)

    if args != [] or invalid != [] or min_samples < 1 do
      raise ArgumentError, "expected options and a positive --min-samples"
    end

    %{
      output: opts[:output],
      min_samples: min_samples,
      trace_gc: opts[:trace_gc] || false,
      phases: opts[:phases] && String.split(opts[:phases], ",")
    }
  end

  def run(opts) do
    {:ok, _} = Application.ensure_all_started(:vortex)
    :erlang.system_flag(:scheduler_wall_time, true)

    IO.puts("Preparing shared precomputed fixtures outside timed regions...")
    ids = Enum.to_list(1..300_000)
    strings = Enum.map(ids, &"v#{&1}")
    table = Array.from_columns!([{"id", ids}, {"s", strings}])
    :rand.seed(:exsss, {20_261_220, 1, 2})
    indices = Enum.take_random(0..299_999, 50_000)
    :erlang.garbage_collect()
    Process.sleep(50)

    phases = [
      {"idle", fn -> Process.sleep(2_000) end, opts.min_samples},
      {"fixture_only",
       fn ->
         xs = Enum.to_list(1..300_000)
         _ = Enum.map(xs, &"v#{&1}")
       end, opts.min_samples},
      {"from_columns", fn -> Array.from_columns!([{"id", ids}, {"s", strings}]) end,
       opts.min_samples},
      {"to_columns", fn -> {:ok, _} = Array.to_columns(table) end, opts.min_samples},
      {"random_indices", fn -> _ = Enum.take_random(0..299_999, 50_000) end, opts.min_samples},
      {"array_take", fn -> {:ok, _} = Array.take(table, indices) end, opts.min_samples},
      {"to_binary", fn -> {:ok, _} = Array.to_binary(table) end, opts.min_samples},
      {"end_to_end",
       fn ->
         e_ids = Enum.to_list(1..300_000)
         e_table = Array.from_columns!([{"id", e_ids}, {"s", Enum.map(e_ids, &"v#{&1}")}])

         for _ <- 1..3 do
           {:ok, _} = Array.to_columns(e_table)
           {:ok, _} = Array.take(e_table, Enum.take_random(0..299_999, 50_000))
           {:ok, _} = Array.to_binary(e_table)
         end
       end, opts.min_samples}
    ]

    dir = Path.join(System.tmp_dir!(), "vortex-diag-#{System.pid()}")
    File.mkdir_p!(dir)
    phases = phases ++ native_phases(dir, table, opts.min_samples)

    phases =
      for {name, _, _} = phase <- phases, name in ["idle" | opts.phases || [name]], do: phase

    results =
      for {name, fun, min_samples} <- phases do
        :erlang.garbage_collect()
        Process.sleep(50)
        res = measure_phase(name, fun, min_samples, opts.trace_gc)

        IO.puts(
          String.pad_trailing(name, 16) <>
            " iters=#{res.iterations} samples=#{res.samples} " <>
            "p50=#{res.p50_ms}ms p95=#{res.p95_ms}ms p99=#{res.p99_ms}ms max=#{res.max_ms}ms " <>
            "stall=#{res.longest_consecutive_stall_samples} gc=#{res.gc_count} " <>
            "rq_max=#{res.max_run_queue} norm_util=#{res.normal_scheduler_util_pct}% " <>
            "dirty_cpu_util=#{res.dirty_cpu_util_pct}% elapsed=#{res.elapsed_ms}ms"
        )

        res
      end

    File.rm_rf!(dir)
    idle = Enum.find(results, &(&1.phase == "idle"))

    results =
      for r <- results, do: Map.put(r, :p99_above_idle_ms, Float.round(r.p99_ms - idle.p99_ms, 2))

    slow = for r <- results, r.p99_above_idle_ms >= 10, do: r.phase

    IO.puts(
      if slow == [],
        do: "Every phase stays below 10 ms above idle at p99",
        else: "Over 10 ms above idle: #{inspect(slow)}"
    )

    report = %{
      generated_at: DateTime.utc_now() |> DateTime.to_iso8601(),
      provenance: Qualification.provenance(),
      harness_sha256: Qualification.sha256_file("scripts/scheduler_diag.exs"),
      seed: 20_261_220,
      heartbeat_interval_us: 10_000,
      trace_gc: opts.trace_gc,
      mix_env: Mix.env(),
      elixir: System.version(),
      otp: System.otp_release(),
      schedulers_online: System.schedulers_online(),
      dirty_cpu_schedulers_online: :erlang.system_info(:dirty_cpu_schedulers_online),
      dirty_io_schedulers: :erlang.system_info(:dirty_io_schedulers),
      threads: inspect_threads(),
      cgroup_cpu_stat: read_cgroup_cpu_stat(),
      phases: results
    }

    if opts.output do
      Qualification.write_json(opts.output, report)
      IO.puts("Wrote #{opts.output}")
    end
  end

  # Work that runs in the engine, on tables, files and a dataset.
  defp native_phases(dir, table, min) do
    paths = for n <- 1..8, do: Path.join(dir, "#{n}.vortex")
    for path <- paths, do: Vortex.write!(path, table, durability: :none)
    file = Vortex.open!(hd(paths))
    dataset = Vortex.Dataset.open!(paths, concurrency: 4)
    compressed = Array.compress!(table)

    group =
      &Vortex.group_by!(&1, :s, [n: :count, total: {:sum, :id}],
        max_rows: 1_000_000,
        max_bytes: 1_000_000_000
      )

    [
      {"full_scan", fn -> file |> Vortex.stream!(batch_size: 65_536) |> Stream.run() end, min},
      {"read", fn -> Vortex.read!(file) end, min},
      {"compress", fn -> Array.compress!(table) end, min},
      {"decompress", fn -> Array.canonicalize!(compressed) end, min},
      {"sort", fn -> Array.sort!(table, desc: :s) end, min},
      {"group", fn -> group.(file) end, min},
      {"multi_file",
       fn ->
         Vortex.aggregate!(dataset, total: {:sum, :id}, last: {:max, :s})
         Vortex.top!(dataset, 100, desc: :s)
       end, min},
      {"concurrent",
       fn ->
         work = [
           fn -> Array.sort!(table, :s) end,
           fn -> group.(file) end,
           fn -> Array.to_binary!(table) end,
           fn -> Vortex.top!(dataset, 100, desc: :s) end
         ]

         for(_ <- 1..4, fun <- work, do: Task.async(fun)) |> Task.await_many(600_000)
       end, min},
      # A burst of memory, and then the time in which it goes back to the system.
      {"reclamation",
       fn ->
         for(_ <- 1..8, do: Task.async(fn -> Array.sort!(table, :s) && :ok end))
         |> Task.await_many(600_000)

         Process.sleep(6_500)
       end, min},
      {"cpu_control",
       fn ->
         cpus = :erlang.system_info(:logical_processors_available)
         burn = "for i in $(seq #{cpus}); do timeout 3 sh -c 'while :; do :; done' & done; wait"
         System.cmd("sh", ["-c", burn])
       end, min}
    ]
  end

  defp measure_phase(name, fun, min_samples, trace_gc) do
    parent = self()
    gc_before = :erlang.statistics(:garbage_collection)
    wall_before = :erlang.statistics(:scheduler_wall_time)
    cpu_before = read_cgroup_cpu_stat()
    t0_us = System.monotonic_time(:microsecond)

    counter = :atomics.new(1, signed: false)

    monitor =
      spawn_link(fn ->
        receive do
          :start ->
            first = System.monotonic_time(:microsecond)
            send(parent, {:monitor_ready, self()})
            heartbeat(parent, counter, first, [], 0, 0, 0)
        end
      end)

    start(monitor, trace_gc)

    receive do
      {:monitor_ready, ^monitor} -> :ok
    end

    worker =
      spawn_link(fn ->
        receive do
          :start -> loop_work(fun, counter, min_samples, 0, parent)
        end
      end)

    start(worker, trace_gc)

    receive do
      {:work_done, ^worker, iterations, worker_reds} ->
        send(monitor, :stop)

        receive do
          {:hb_result, observations, max_rq, mon_reds, longest_stall} ->
            elapsed_ms = Float.round((System.monotonic_time(:microsecond) - t0_us) / 1000.0, 1)
            wall_after = :erlang.statistics(:scheduler_wall_time)
            gc_after = :erlang.statistics(:garbage_collection)

            {gc_before_n, gc_before_words, _} = gc_before
            {gc_after_n, gc_after_words, _} = gc_after

            {norm_util, dirty_util} = scheduler_utils(wall_before, wall_after)
            sorted = observations |> Enum.map(&elem(&1, 1)) |> Enum.sort()

            %{
              phase: name,
              iterations: iterations,
              elapsed_ms: elapsed_ms,
              samples: length(sorted),
              p50_ms: pct_ms(sorted, 50),
              p95_ms: pct_ms(sorted, 95),
              p99_ms: pct_ms(sorted, 99),
              max_ms: if(sorted == [], do: 0.0, else: Float.round(List.last(sorted) / 1000.0, 2)),
              longest_consecutive_stall_samples: longest_stall,
              gc_count: gc_after_n - gc_before_n,
              gc_words_reclaimed: gc_after_words - gc_before_words,
              max_run_queue: max_rq,
              worker_reductions: worker_reds,
              monitor_reductions: mon_reds,
              normal_scheduler_util_pct: norm_util,
              dirty_cpu_util_pct: dirty_util,
              heartbeat_observations_us:
                Enum.map(observations, fn {at, late} -> [at - t0_us, late] end),
              cgroup_cpu_stat_before: cpu_before,
              cgroup_cpu_stat_after: read_cgroup_cpu_stat(),
              gc_pauses_us:
                if(trace_gc, do: gc_pauses(%{monitor => :monitor, worker => :worker}, t0_us))
            }
        end
    end
  end

  defp start(pid, trace_gc) do
    if trace_gc, do: 1 = :erlang.trace(pid, true, [:garbage_collection, :monotonic_timestamp])
    send(pid, :start)
  end

  defp gc_pauses(roles, phase_start) do
    drain_gc_trace(:erlang.trace_delivered(:all), roles, phase_start, %{}, [])
  end

  defp drain_gc_trace(ref, roles, phase_start, starts, pauses) do
    receive do
      {:trace_ts, pid, event, _, at} when event in [:gc_minor_start, :gc_major_start] ->
        kind = if event == :gc_minor_start, do: :minor, else: :major
        drain_gc_trace(ref, roles, phase_start, Map.put(starts, {pid, kind}, at), pauses)

      {:trace_ts, pid, event, _, at} when event in [:gc_minor_end, :gc_major_end] ->
        kind = if event == :gc_minor_end, do: :minor, else: :major
        {started, starts} = Map.pop(starts, {pid, kind})
        start_us = System.convert_time_unit(started, :native, :microsecond)
        pause_us = System.convert_time_unit(at - started, :native, :microsecond)

        pause = %{
          process: Map.fetch!(roles, pid),
          kind: kind,
          offset_us: start_us - phase_start,
          pause_us: pause_us
        }

        drain_gc_trace(ref, roles, phase_start, starts, [pause | pauses])

      {:trace_delivered, :all, ^ref} ->
        Enum.reverse(pauses)
    end
  end

  defp loop_work(fun, counter, min_samples, iter, parent) do
    fun.()
    iter = iter + 1
    count = :atomics.get(counter, 1)

    if count >= min_samples do
      {:reductions, reds} = Process.info(self(), :reductions)
      send(parent, {:work_done, self(), iter, reds})
    else
      loop_work(fun, counter, min_samples, iter, parent)
    end
  end

  defp heartbeat(parent, counter, expected_us, acc, max_rq, cur_stall, max_stall) do
    receive do
      :stop ->
        {:reductions, reds} = Process.info(self(), :reductions)
        send(parent, {:hb_result, Enum.reverse(acc), max_rq, reds, max(cur_stall, max_stall)})
    after
      10 ->
        now_us = System.monotonic_time(:microsecond)
        lateness_us = max(now_us - expected_us - 10_000, 0)
        :atomics.add(counter, 1, 1)
        rq = :erlang.statistics(:run_queue)
        new_max_rq = max(rq, max_rq)

        {next_stall, next_max_stall} =
          if lateness_us >= 10_000 do
            s = cur_stall + 1
            {s, max(s, max_stall)}
          else
            {0, max_stall}
          end

        heartbeat(
          parent,
          counter,
          now_us,
          [{now_us, lateness_us} | acc],
          new_max_rq,
          next_stall,
          next_max_stall
        )
    end
  end

  defp pct_ms([], _), do: 0.0

  defp pct_ms(sorted, pct) do
    idx = div((length(sorted) - 1) * pct, 100)
    Float.round(Enum.at(sorted, idx) / 1000.0, 2)
  end

  defp scheduler_utils(before, after_list) do
    b_map = Map.new(before, fn {id, a, t} -> {id, {a, t}} end)
    n_norm = :erlang.system_info(:schedulers)
    n_norm_online = :erlang.system_info(:schedulers_online)
    n_dirty_online = :erlang.system_info(:dirty_cpu_schedulers_online)

    {norm_a, norm_t, dirty_a, dirty_t} =
      Enum.reduce(after_list, {0, 0, 0, 0}, fn {id, a2, t2}, {na, nt, da, dt} ->
        {a1, t1} = Map.get(b_map, id, {0, 0})
        da_i = max(a2 - a1, 0)
        dt_i = max(t2 - t1, 0)

        cond do
          id <= n_norm_online -> {na + da_i, nt + dt_i, da, dt}
          id > n_norm and id <= n_norm + n_dirty_online -> {na, nt, da + da_i, dt + dt_i}
          true -> {na, nt, da, dt}
        end
      end)

    norm_pct = if norm_t > 0, do: Float.round(norm_a * 100.0 / norm_t, 1), else: 0.0
    dirty_pct = if dirty_t > 0, do: Float.round(dirty_a * 100.0 / dirty_t, 1), else: 0.0
    {norm_pct, dirty_pct}
  end

  defp inspect_threads do
    case File.ls("/proc/self/task") do
      {:ok, tids} ->
        tids
        |> Enum.map(fn tid ->
          case File.read("/proc/self/task/#{tid}/comm") do
            {:ok, name} -> String.trim(name)
            _ -> "unknown"
          end
        end)
        |> Enum.frequencies()

      _ ->
        %{}
    end
  end

  defp read_cgroup_cpu_stat do
    with {:ok, membership} <- File.read("/proc/self/cgroup"),
         [_, path] <- Regex.run(~r/^0::(.*)$/m, membership),
         {:ok, stat} <- File.read(Path.join(["/sys/fs/cgroup", path, "cpu.stat"])) do
      String.trim(stat)
    else
      _ -> nil
    end
  end
end

M0Diag.run(M0Diag.parse_args(System.argv()))
