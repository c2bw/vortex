# MIX_ENV=prod VORTEX_SOAK_SECONDS=1800 mix run scripts/soak.exs [output_json]
#
# A run passes from an hour on, with samples every 10 s, all operations, no failure and no
# sustained growth of memory. Every five minutes all workers rest for 30 s, which shows what the
# process keeps when it has nothing to do.
Code.require_file("qualification.exs", __DIR__)

defmodule VortexSoak do
  require Vortex
  alias Vortex.{Array, Dataset, Error, Session, Writer}
  alias VortexQualification, as: Qualification
  import Vortex.Expr

  @schema [{"id", :u64}, {"status", :u16}, {"payload", :utf8}]
  @rows 50_000
  @timeout 5_000
  @all ~w(read halt take write corrupt abort retained killed)a ++
         ~w(top group dataset dataset_halt dataset_killed rows deadline)a ++
         ~w(prepared arrow buffer compress sort partitions cancelled)a
  # VORTEX_SOAK_OPERATIONS=top,group runs only those, to find the cause of a finding.
  @operations (case System.get_env("VORTEX_SOAK_OPERATIONS") do
                 nil -> @all
                 names -> Enum.filter(@all, &(Atom.to_string(&1) in String.split(names, ",")))
               end)
  @outcomes @operations ++ [:busy, :mismatch, :stale_reply]
  @cycle_ms 300_000
  @rest_ms 30_000
  @resources ~w(active_jobs files arrays plans cursors writers jobs stages pending_cleanup prefetch_workers)a

  def run(dir, seconds, interval, seed, output) do
    fixture = Path.join(dir, "events.vortex")
    corrupt = Path.join(dir, "corrupt.vortex")
    write_fixture(fixture)
    File.write!(corrupt, "VTXF-corrupt-payload")
    provenance = Qualification.provenance()
    journal = output <> ".samples.jsonl"
    File.mkdir_p!(Path.dirname(journal))
    File.write!(journal, Jason.encode!(%{provenance: provenance, seed: seed}) <> "\n")

    :erlang.garbage_collect()
    heartbeat = start_heartbeat()
    :persistent_term.put({__MODULE__, :heartbeat}, heartbeat)
    baseline = take_sample(0)
    started = Qualification.monotonic_ms()
    normal_ms = div(seconds * 3_000, 4)
    constrained_ms = seconds * 1_000 - normal_ms

    normal = phase(:normal, normal_ms, interval, seed, fixture, corrupt, dir, nil, journal)
    {:ok, tight} = Session.new(max_active_jobs: 2, max_queued: 2)

    constrained =
      phase(:constrained, constrained_ms, interval, seed, fixture, corrupt, dir, tight, journal)

    {:ok, tight_metrics} = Session.metrics(tight)
    :ok = Session.close(tight)
    work_elapsed_ms = normal.sampled_elapsed_ms + constrained.sampled_elapsed_ms
    after_drain = drain(baseline, started)
    # Free native memory goes back to the OS some seconds after the last work.
    Process.sleep(8_000)
    settled = take_sample(Qualification.monotonic_ms() - started)

    outcomes = Map.merge(normal.outcomes, constrained.outcomes, fn _, a, b -> a + b end)

    failures =
      []
      |> check(outcomes.mismatch == 0, "data or operation mismatch")
      |> check(outcomes.stale_reply == 0, "stale native reply")
      |> check(
        after_drain.drained,
        "native resources or descriptors did not drain within deadline"
      )
      |> check(work_elapsed_ms >= seconds * 1_000, "work interval was shorter than requested")
      |> check(
        Enum.all?(@operations, &(outcomes[&1] > 0)),
        "one or more operations never completed"
      )

    # Persistent tail growth is a signal for review rather than evidence of a leak.
    # Require at least 12 samples per phase for this comparison.
    trends = Enum.filter([normal, constrained], & &1.sustained_rss_growth)
    rests = Enum.filter(normal.samples ++ constrained.samples, &(&1.resting_ms >= 15_000))

    qualified =
      @operations == @all and seconds >= 3_600 and interval == 10_000 and failures == [] and
        trends == []

    report = %{
      status:
        cond do
          failures != [] -> :fail
          qualified -> :pass
          true -> :unverified
        end,
      generated_at: DateTime.utc_now(),
      requested_seconds: seconds,
      actual_work_seconds: work_elapsed_ms / 1_000,
      actual_wall_seconds: (Qualification.monotonic_ms() - started) / 1_000,
      interval_seconds: interval / 1_000,
      seed: seed,
      outcomes: outcomes,
      provenance: provenance,
      harness_sha256: Qualification.sha256_file("scripts/soak.exs"),
      constrained_session: tight_metrics.session,
      baseline: baseline,
      phases: [normal, constrained],
      resting_rss_bytes: Enum.map(rests, & &1.rss_bytes),
      after_drain: after_drain,
      settled: settled,
      failures: failures
    }

    Qualification.write_json(output, report)
    File.rm!(journal)
    IO.puts("Soak #{report.status}, #{report.actual_work_seconds}s of work, #{inspect(outcomes)}")
    if failures != [], do: raise("soak failed, see #{output}")
  end

  defp check(failures, true, _message), do: failures
  defp check(failures, false, message), do: [message | failures]

  defp write_fixture(path) do
    ids = Enum.to_list(0..(@rows - 1))

    fixture =
      Array.from_columns!(
        [
          {"id", ids},
          {"status", Enum.map(ids, &if(rem(&1, 100) == 0, do: 503, else: 200))},
          {"payload", Enum.map(ids, &"event-#{rem(&1, 64)}")}
        ],
        schema: @schema
      )

    :ok = Vortex.write(path, fixture, chunk_rows: 2048)

    # The same rows in eight files, more than a filtered stream opens ahead.
    folder = dataset_folder(path)
    File.mkdir_p!(folder)

    for part <- 0..7 do
      rows = Array.slice!(fixture, part * 6_250, 6_250)
      :ok = Vortex.write(Path.join(folder, "part-#{part}.vortex"), rows, chunk_rows: 2048)
    end

    matching = Enum.filter(ids, &(rem(&1, 64) in 10..19))

    :persistent_term.put(__MODULE__, %{
      ids: Enum.to_list(0..49_900//100),
      groups:
        for status <- [503, 200] do
          group = Enum.filter(matching, &(if(rem(&1, 100) == 0, do: 503, else: 200) == status))

          %{
            "status" => status,
            "rows" => length(group),
            "events" => group |> Enum.uniq_by(&rem(&1, 64)) |> length(),
            "median" => median(group),
            "low" => Enum.count(group, &(&1 < 1_000))
          }
        end
    })
  end

  defp dataset_folder(fixture), do: Path.join(Path.dirname(fixture), "dataset")

  defp median(sorted) do
    middle = div(length(sorted), 2)

    if rem(length(sorted), 2) == 1,
      do: Enum.at(sorted, middle) * 1.0,
      else: (Enum.at(sorted, middle - 1) + Enum.at(sorted, middle)) / 2
  end

  defp phase(name, duration, interval, seed, fixture, corrupt, dir, session, journal) do
    IO.puts("Starting #{name} phase for #{duration / 1_000}s")
    opts = [timeout: @timeout, session: session]
    # The first is set to stop, and the second while the workers rest.
    stop = :atomics.new(2, [])
    counters = :atomics.new(length(@outcomes), [])
    indices = @outcomes |> Enum.with_index(1) |> Map.new()
    start = Qualification.monotonic_ms()

    tasks =
      for worker_id <- 1..6 do
        Task.async(fn ->
          :rand.seed(:exsss, {seed + worker_id, worker_id * 17, 99})
          path = Path.join(dir, "writer-#{worker_id}.vortex")

          batch =
            Array.from_columns!([{"id", [42]}, {"status", [200]}, {"payload", ["writer"]}],
              schema: @schema
            )

          while_running(stop, fn ->
            operation = Enum.at(@operations, :rand.uniform(length(@operations)) - 1)

            outcome =
              try do
                perform(operation, fixture, corrupt, path, batch, opts)
              rescue
                e in Error -> if e.code == :busy, do: :busy, else: :mismatch
              end

            if outcome == :mismatch, do: IO.puts("mismatch in #{operation}")
            :atomics.add(counters, indices[outcome], 1)
            if outcome == :busy, do: Process.sleep(1)

            receive do
              {:vortex_reply, _, _} -> :atomics.add(counters, indices.stale_reply, 1)
            after
              0 -> :ok
            end
          end)
        end)
      end

    samples = collect_samples(name, start, start + duration, interval, start, {journal, stop}, [])
    sampled_elapsed_ms = Qualification.monotonic_ms() - start
    :atomics.put(stop, 1, 1)
    Task.await_many(tasks, 30_000)
    outcomes = Map.new(indices, fn {operation, i} -> {operation, :atomics.get(counters, i)} end)

    busy = Enum.filter(samples, &(&1.resting_ms == 0))
    tail = Enum.drop(busy, div(length(busy), 3))
    slope = Qualification.rss_slope(tail)
    head_rss = tail |> Enum.take(3) |> Enum.map(& &1.rss_bytes) |> Qualification.median()
    tail_rss = tail |> Enum.take(-3) |> Enum.map(& &1.rss_bytes) |> Qualification.median()

    %{
      phase: name,
      sampled_elapsed_ms: sampled_elapsed_ms,
      elapsed_ms: Qualification.monotonic_ms() - start,
      outcomes: outcomes,
      rss_slope_bytes_per_second: slope,
      sustained_rss_growth:
        length(busy) >= 12 and slope > 0 and tail_rss - head_rss > 8 * 1_048_576,
      samples: samples
    }
  end

  defp while_running(stop, operation) do
    if :atomics.get(stop, 1) == 0 do
      if :atomics.get(stop, 2) == 0, do: operation.(), else: Process.sleep(20)
      while_running(stop, operation)
    end
  end

  defp collect_samples(phase, start, deadline, interval, next, {journal, stop} = to, samples) do
    Process.sleep(max(0, min(next, deadline) - Qualification.monotonic_ms()))
    now = Qualification.monotonic_ms()
    # How long the workers have rested when the sample is taken.
    into = rem(now - start, @cycle_ms) - (@cycle_ms - @rest_ms)
    sample = take_sample(now - start) |> Map.put(:resting_ms, max(into, 0))
    :atomics.put(stop, 2, if(into >= 0, do: 1, else: 0))
    File.write!(journal, Jason.encode!(Map.put(sample, :phase, phase)) <> "\n", [:append])

    if now >= deadline and samples != [] do
      Enum.reverse([sample | samples])
    else
      collect_samples(phase, start, deadline, interval, next + interval, to, [
        sample | samples
      ])
    end
  end

  defp take_sample(elapsed_ms) do
    lengths =
      for pid <- Process.list(),
          {:message_queue_len, length} <- [Process.info(pid, :message_queue_len)],
          do: length

    Map.merge(Qualification.memory(), %{
      elapsed_ms: elapsed_ms,
      processes: length(lengths),
      threads: threads(),
      scheduler_lateness: lateness(),
      max_mailbox_len: Enum.max(lengths, fn -> 0 end)
    })
  end

  defp threads do
    [_, count] = Regex.run(~r/^Threads:\s+(\d+)$/m, File.read!("/proc/self/status"))
    String.to_integer(count)
  end

  # A process that wants to wake every 10 ms and notes by how much it was late.
  defp start_heartbeat do
    spawn_link(fn ->
      Process.flag(:priority, :normal)
      heartbeat(System.monotonic_time(:microsecond), [])
    end)
  end

  defp heartbeat(last, late) do
    receive do
      {:take, from} ->
        send(from, {:late, Enum.sort(late)})
        heartbeat(System.monotonic_time(:microsecond), [])
    after
      10 ->
        now = System.monotonic_time(:microsecond)
        heartbeat(now, [max(now - last - 10_000, 0) | late])
    end
  end

  # In milliseconds, since the last sample.
  defp lateness do
    send(:persistent_term.get({__MODULE__, :heartbeat}), {:take, self()})

    receive do
      {:late, []} ->
        nil

      {:late, late} ->
        at = fn share -> Enum.at(late, floor((length(late) - 1) * share)) / 1_000 end
        %{p50: at.(0.5), p95: at.(0.95), p99: at.(0.99), max: at.(1.0)}
    end
  end

  defp drain(baseline, start), do: drain(baseline, start, Qualification.monotonic_ms() + 10_000)

  defp drain(baseline, start, deadline) do
    for pid <- Process.list(), do: :erlang.garbage_collect(pid)
    sample = take_sample(Qualification.monotonic_ms() - start)

    drained =
      Enum.all?(@resources, &(sample.runtime[&1] <= baseline.runtime[&1])) and
        sample.open_fds <= baseline.open_fds

    if drained or Qualification.monotonic_ms() >= deadline do
      Map.put(sample, :drained, drained)
    else
      Process.sleep(100)
      drain(baseline, start, deadline)
    end
  end

  defp perform(:read, fixture, _, _, _, opts) do
    Vortex.with_file!(fixture, opts, fn file ->
      plan =
        file
        |> Vortex.scan()
        |> Vortex.filter(gte(col("status"), lit(500, :u16)))
        |> Vortex.select(["id"])

      ids =
        Vortex.stream!(plan, batch_size: 1024, timeout: @timeout)
        |> Enum.flat_map(&Array.to_columns!(&1)["id"])

      if ids == Enum.to_list(0..49_900//100), do: :read, else: :mismatch
    end)
  end

  defp perform(:halt, fixture, _, _, _, opts) do
    Vortex.with_file!(fixture, opts, fn file ->
      [first] =
        file |> Vortex.scan() |> Vortex.stream!(batch_size: 64, timeout: @timeout) |> Enum.take(1)

      if Array.to_columns!(first)["id"] == Enum.to_list(0..63), do: :halt, else: :mismatch
    end)
  end

  defp perform(:take, fixture, _, _, _, opts) do
    Vortex.with_file!(fixture, opts, fn file ->
      indices = [0, 500, 0, 49_999]
      taken = Vortex.take(file, indices, timeout: @timeout) |> Error.unwrap!()
      if Array.to_columns!(taken)["id"] == indices, do: :take, else: :mismatch
    end)
  end

  defp perform(:retained, fixture, _, _, _, opts) do
    child =
      Vortex.with_file!(fixture, opts, fn file ->
        [first] =
          file
          |> Vortex.scan()
          |> Vortex.stream!(batch_size: 64, prefetch: 1, timeout: @timeout)
          |> Enum.take(1)

        first |> Array.child!("id") |> Array.slice!(7, 4)
      end)

    Process.sleep(3)
    if Array.to_list!(child) == [7, 8, 9, 10], do: :retained, else: :mismatch
  end

  defp perform(:write, _, _, path, batch, opts) do
    try do
      case Writer.write_stream(path, [batch], opts ++ [durability: :none, overwrite: true]) do
        {:ok, %{rows: 1}} ->
          Vortex.with_file!(path, opts, fn file ->
            read = Vortex.take(file, [0], timeout: @timeout) |> Error.unwrap!()

            if Array.to_columns!(read) == Array.to_columns!(batch),
              do: :write,
              else: :mismatch
          end)

        {:error, %Error{code: :busy}} ->
          :busy

        _ ->
          :mismatch
      end
    after
      File.rm(path)
    end
  end

  defp perform(:abort, _, _, path, batch, opts) do
    with {:ok, writer} <-
           Writer.open(path, @schema, Keyword.drop(opts, [:timeout]) ++ [durability: :none]) do
      appended =
        try do
          Writer.append(writer, batch, timeout: @timeout)
        after
          :ok = Writer.abort(writer)
        end

      case appended do
        :ok -> if File.exists?(path), do: :mismatch, else: :abort
        {:error, %Error{code: :busy}} -> :busy
        _ -> :mismatch
      end
    else
      {:error, %Error{code: :busy}} -> :busy
      _ -> :mismatch
    end
  end

  defp perform(:corrupt, _, corrupt, _, _, opts) do
    case Vortex.open(corrupt, opts) do
      {:error, %Error{code: :invalid_format}} -> :corrupt
      {:error, %Error{code: :busy}} -> :busy
      _ -> :mismatch
    end
  end

  # Both the file and the folder, in one pass over each.
  defp perform(:top, fixture, _, _, _, opts) do
    results =
      for source <- [fixture, dataset_folder(fixture)] do
        with_source(source, opts, fn source ->
          source
          |> Vortex.rename(id: :number)
          |> Vortex.with_columns(half: Vortex.expr(number / 2))
          |> Vortex.top!(3, [desc: :status, desc: :number], timeout: @timeout)
          |> Array.to_rows!()
          |> Enum.map(&{&1["number"], &1["half"]})
        end)
      end

    expected = [{49_900, 24_950.0}, {49_800, 24_900.0}, {49_700, 24_850.0}]
    if results == [expected, expected], do: :top, else: :mismatch
  end

  defp perform(:group, fixture, _, _, _, opts) do
    results =
      for source <- [fixture, dataset_folder(fixture)] do
        with_source(source, opts, fn source ->
          source
          |> Vortex.filter(Vortex.expr(payload =~ ~r/^event-1\d$/))
          |> Vortex.group_by!(
            :status,
            [
              rows: :count,
              events: {:count_distinct, :payload},
              median: {:median, :id},
              low: {:count, where: Vortex.expr(id < 1_000)}
            ],
            order_by: [desc: :status],
            timeout: @timeout
          )
          |> Array.to_rows!()
        end)
      end

    expected = :persistent_term.get(__MODULE__).groups
    if results == [expected, expected], do: :group, else: :mismatch
  end

  defp perform(:dataset, fixture, _, _, _, opts) do
    ids = fixture |> failed_rows(opts) |> Enum.map(& &1.id)
    if ids == :persistent_term.get(__MODULE__).ids, do: :dataset, else: :mismatch
  end

  # Stops while the stream holds later files open.
  defp perform(:dataset_halt, fixture, _, _, _, opts) do
    ids = fixture |> failed_rows(opts) |> Enum.take(70) |> Enum.map(& &1.id)
    if ids == Enum.to_list(0..6_900//100), do: :dataset_halt, else: :mismatch
  end

  defp perform(:dataset_killed, fixture, _, _, _, opts) do
    kill(:dataset_killed, fn stop -> fixture |> failed_rows(opts) |> Enum.each(stop) end)
  end

  defp perform(:rows, _, _, path, _, opts) do
    # Two full batches and a part of one.
    rows = Stream.map(1..20_500, &%{id: &1, name: "n#{rem(&1, 9)}"})

    try do
      :ok = Vortex.write!(path, rows, opts ++ [durability: :none, overwrite: true])
      total = Vortex.with_file!(path, opts, &Vortex.sum!(&1, :id, timeout: @timeout))
      if total == div(20_500 * 20_501, 2), do: :rows, else: :mismatch
    after
      File.rm(path)
    end
  end

  # Gives up while the engine is working. Finishing in time is right as well.
  defp perform(:deadline, fixture, _, _, _, opts) do
    with_source(dataset_folder(fixture), opts, fn source ->
      case Vortex.aggregate(source, [n: {:count_distinct, :id}], timeout: 1) do
        {:ok, %{n: @rows}} -> :deadline
        {:error, %Error{code: :timeout}} -> :deadline
        {:error, %Error{code: :busy}} -> :busy
        _ -> :mismatch
      end
    end)
  end

  # One plan, compiled once, that three processes read.
  defp perform(:prepared, fixture, _, _, _, opts) do
    Vortex.with_file!(fixture, opts, fn file ->
      plan =
        file
        |> Vortex.filter(Vortex.expr(status >= 500))
        |> Vortex.select(["id"])
        |> Vortex.prepare!()

      sums =
        1..3
        |> Enum.map(fn _ -> Task.async(fn -> Vortex.sum(plan, :id, timeout: @timeout) end) end)
        |> Task.await_many(30_000)

      cond do
        Enum.all?(sums, &(&1 == {:ok, 12_475_000})) -> :prepared
        Enum.any?(sums, &match?({:error, %Error{code: :busy}}, &1)) -> :busy
        true -> :mismatch
      end
    end)
  end

  defp perform(:arrow, fixture, _, _, _, opts) do
    Vortex.with_file!(fixture, opts, fn file ->
      range = Vortex.row_range(file, :rand.uniform(40_000) - 1, 5_000)
      table = Vortex.collect!(range, timeout: @timeout)

      copy =
        range
        |> Vortex.Arrow.to_ipc_stream!(
          batch_size: 1_024,
          compression: Enum.random([:none, :zstd])
        )
        |> Vortex.Arrow.from_ipc_stream!()

      if Array.to_columns!(copy) == Array.to_columns!(table), do: :arrow, else: :mismatch
    end)
  end

  # Binaries that share native memory, some of which outlive their arrays.
  defp perform(:buffer, _, _, _, _, _) do
    count = :rand.uniform(50_000)
    data = :rand.bytes(count * 8)
    array = Array.from_buffer!(data, :u64)
    {:ok, shared} = Vortex.ArrowView.values(array, count * 8)
    {copy, nil} = Array.to_buffer!(array)
    part = binary_part(shared, div(count, 2) * 8, 8)
    Process.put(:kept, part)
    if shared == data and copy == data, do: :buffer, else: :mismatch
  end

  defp perform(:compress, _, _, _, _, opts) do
    ids = Enum.to_list(1..20_000)
    texts = Enum.map(ids, &"text #{rem(&1 * 7, 1_000)}")
    table = Array.from_columns!(id: ids, text: texts)
    preset = Enum.random([:default, :compact, :none])

    case Array.to_binary(table, compression: preset, timeout: @timeout) do
      {:ok, bytes} ->
        columns =
          Vortex.with_file!({:binary, bytes}, opts, &Array.to_columns!(Vortex.collect!(&1)))

        if columns == %{"id" => ids, "text" => texts}, do: :compress, else: :mismatch

      {:error, %Error{code: :busy}} ->
        :busy
    end
  end

  defp perform(:sort, fixture, _, _, _, opts) do
    Vortex.with_file!(fixture, opts, fn file ->
      sorted = file |> Vortex.collect!(timeout: @timeout) |> Array.sort!([:status, desc: :id])
      ids = Array.child!(sorted, "id")

      if Array.at!(ids, 0) == 49_999 and Array.at!(ids, 49_999) == 0, do: :sort, else: :mismatch
    end)
  end

  # Writes a folder for each value, finds the files again and reads some of them.
  defp perform(:partitions, _, _, path, _, opts) do
    folder = path <> ".parts"
    ids = Enum.to_list(1..3_000)

    try do
      table = Array.from_columns!(id: ids, part: Enum.map(ids, &rem(&1, 5)))

      :ok =
        Vortex.write!(folder, table,
          partition_by: :part,
          durability: :none,
          session: opts[:session]
        )

      dataset = Dataset.open!(folder, opts)
      count = dataset |> Vortex.filter(Vortex.expr(part >= 3)) |> Vortex.count!(timeout: @timeout)

      if length(Dataset.sources(dataset)) == 5 and count == 1_200,
        do: :partitions,
        else: :mismatch
    after
      File.rm_rf!(folder)
    end
  end

  # Cancels a cursor while its read-ahead is at work.
  defp perform(:cancelled, fixture, _, _, _, opts) do
    Vortex.with_file!(fixture, opts, fn file ->
      {:ok, cursor} =
        file |> Vortex.scan() |> Vortex.Scan.cursor(batch_size: 1_000, prefetch: 2) |> busy_or()

      for _ <- 1..:rand.uniform(3),
          do: {:ok, _} = Vortex.Cursor.next(cursor, timeout: @timeout) |> busy_or()

      :ok = Vortex.Cursor.cancel(cursor)

      case Vortex.Cursor.next(cursor, timeout: @timeout) do
        {:error, %Error{code: :cancelled}} -> :cancelled
        {:error, %Error{code: :busy}} -> :busy
        _ -> :mismatch
      end
    end)
  end

  defp perform(:killed, fixture, _, _, _, opts) do
    kill(:killed, fn stop ->
      Vortex.with_file!(fixture, opts, fn file ->
        file
        |> Vortex.scan()
        |> Vortex.stream!(batch_size: 64, prefetch: 1, timeout: @timeout)
        |> Enum.each(stop)
      end)
    end)
  end

  defp busy_or({:error, %Error{code: :busy} = error}), do: raise(error)
  defp busy_or(result), do: result

  defp failed_rows(fixture, opts) do
    dataset_folder(fixture)
    |> Dataset.open!(opts)
    |> Vortex.filter(Vortex.expr(status >= 500))
    |> Vortex.stream_rows!(keys: :atoms, batch_size: 40, timeout: @timeout)
  end

  defp with_source(source, opts, fun) do
    if File.dir?(source),
      do: fun.(Dataset.open!(source, opts)),
      else: Vortex.with_file!(source, opts, fun)
  end

  # Runs `work` in a process that is killed when it calls the function given to it.
  defp kill(outcome, work) do
    parent = self()
    ready = make_ref()

    {pid, monitor} =
      spawn_monitor(fn ->
        try do
          work.(fn _ ->
            send(parent, ready)

            receive do
              ^ready -> :ok
            after
              @timeout -> exit(:owner_kill_deadline)
            end
          end)
        rescue
          e in Error -> exit(e.code)
        end
      end)

    receive do
      ^ready ->
        Process.exit(pid, :kill)

        receive do
          {:DOWN, ^monitor, :process, ^pid, :killed} -> outcome
          {:DOWN, ^monitor, :process, ^pid, _} -> :mismatch
        after
          @timeout -> :mismatch
        end

      {:DOWN, ^monitor, :process, ^pid, :busy} ->
        :busy

      {:DOWN, ^monitor, :process, ^pid, _} ->
        :mismatch
    after
      @timeout ->
        Process.exit(pid, :kill)
        Process.demonitor(monitor, [:flush])
        :mismatch
    end
  end
end

seconds = String.to_integer(System.get_env("VORTEX_SOAK_SECONDS", "3600"))
interval = String.to_integer(System.get_env("VORTEX_SOAK_INTERVAL_S", "10"))
seed = String.to_integer(System.get_env("VORTEX_SOAK_SEED", "20261220"))
output = List.first(System.argv()) || "bench/results/soak-final-linux-x86_64.json"

if seconds < 2 or interval < 1,
  do: raise(ArgumentError, "soak requires positive intervals and at least two seconds")

dir =
  Path.join(
    System.tmp_dir!(),
    "vortex-soak-#{System.pid()}-#{System.unique_integer([:positive])}"
  )

File.mkdir!(dir)

try do
  VortexSoak.run(dir, seconds, interval * 1_000, seed, output)
after
  File.rm_rf!(dir)
end
