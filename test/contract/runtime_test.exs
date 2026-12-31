defmodule Vortex.RuntimeTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Native, Runtime, Session, Writer}
  alias Vortex.Test.Barrier

  setup do
    Barrier.reset()

    dir =
      Path.join(
        System.tmp_dir!(),
        "vortex-runtime-#{Base.encode16(:crypto.strong_rand_bytes(6))}"
      )

    File.mkdir!(dir)

    on_exit(fn ->
      Barrier.reset()
      File.rm_rf!(dir)
    end)

    path = Path.join(dir, "events.vortex")
    :ok = Vortex.write(path, Array.from_columns!([{"id", [1, 2, 3]}], schema: [{"id", :u64}]))
    %{path: path, dir: dir}
  end

  test "G4 session options are validated" do
    assert_raise ArgumentError, fn -> Session.new(max_active_jobs: 0) end
    assert_raise ArgumentError, fn -> Session.new(max_active_jobs: 17) end
    assert_raise ArgumentError, fn -> Session.new(queue: 4) end
    assert_raise ArgumentError, fn -> Session.new(max_queued: -1) end

    assert_raise ArgumentError, fn ->
      Writer.open("/tmp/x.vortex", [{"id", :u64}], session: :x)
    end
  end

  test "G4 two sessions under asymmetric load", %{path: path} do
    {:ok, narrow} = Session.new(max_active_jobs: 1, max_queued: 0)
    {:ok, wide} = Session.new(max_active_jobs: 4)
    narrow_file = Vortex.open!(path, session: narrow)
    wide_file = Vortex.open!(path, session: wide)

    Barrier.arm(:first_poll)
    blocked = Task.async(fn -> Vortex.read(narrow_file) end)
    gate = Barrier.await(:first_poll)

    # The narrow session is saturated; its next request fails fast without queueing.
    assert {:error, %Error{code: :busy}} = Vortex.read(narrow_file)
    assert {:error, %Error{code: :busy}} = Vortex.take(narrow_file, [0])
    # The wide session is unaffected.
    for _ <- 1..3, do: assert({:ok, _} = Vortex.read(wide_file))

    assert {:ok, %{session: %{active_jobs: 1, busy_rejections: 2}}} = Session.metrics(narrow)
    Barrier.release(gate)
    assert {:ok, _} = Task.await(blocked)
    assert {:ok, _} = Vortex.read(narrow_file)

    assert {:ok, %{session: %{active_jobs: 0, admitted: admitted}}} = Session.metrics(narrow)
    assert admitted == 3
    assert {:ok, %{session: %{active_jobs: 0, busy_rejections: 0}}} = Session.metrics(wide)
  end

  test "G4 no request is turned away while a job or a place in the queue is free", %{path: path} do
    # As many callers as jobs and places together, each with one request at a time.
    for {jobs, queued} <- [{4, 16}, {4, 3}, {1, 1}, {4, 0}] do
      {:ok, session} = Session.new(max_active_jobs: jobs, max_queued: queued)
      file = Vortex.open!(path, session: session)

      results =
        1..(jobs + queued)
        |> Enum.map(fn _ -> Task.async(fn -> for _ <- 1..200, do: Vortex.take(file, [1]) end) end)
        |> Task.await_many(60_000)
        |> List.flatten()

      assert Enum.all?(results, &match?({:ok, _}, &1)), "#{jobs} jobs, #{queued} places"
      assert {:ok, %{session: %{active_jobs: 0, queued_jobs: 0}}} = Session.metrics(session)
    end
  end

  test "G4 a partitioned write turns away no request", %{path: path, dir: dir} do
    # The writer and its readers fill all places. What it runs beside its first job has none.
    {:ok, session} = Session.new(max_active_jobs: 4, max_queued: 16)
    file = Vortex.open!(path, session: session)
    table = Array.from_columns!(id: 1..4_000, k: Enum.map(1..4_000, &rem(&1, 40)))
    opts = [partition_by: :k, overwrite: true, durability: :none, session: session]

    writer =
      Task.async(fn -> for _ <- 1..6, do: Vortex.write(Path.join(dir, "k"), table, opts) end)

    rounds =
      Stream.repeatedly(fn ->
        1..19 |> Enum.map(fn _ -> Task.async(fn -> Vortex.take(file, [1]) end) end)
      end)
      |> Stream.map(&Task.await_many(&1, 60_000))
      |> Enum.reduce_while([], fn results, all ->
        failed = Enum.reject(results, &match?({:ok, _}, &1))
        {if(Process.alive?(writer.pid), do: :cont, else: :halt), failed ++ all}
      end)

    assert rounds == []
    assert Enum.uniq(Task.await(writer, 60_000)) == [:ok]

    assert {:ok, %{session: %{active_jobs: 0, queued_jobs: 0, busy_rejections: 0}}} =
             Session.metrics(session)
  end

  test "extra requests take a job but no place in the queue" do
    limiter = Native.limiter_new(2, 1)
    ask = &Native.limiter_acquire(limiter, &1, 5_000)
    assert {:ok, {:permit, extra}} = ask.({self(), :extra})
    assert {:ok, {:permit, first}} = ask.(self())
    assert {:ok, {:queued, nil}} = ask.(self())
    assert {:ok, {:queued, nil}} = ask.(self())
    assert {:error, :busy} = ask.(self())
    assert Native.limiter_stats(limiter) == {2, 2}
    Native.permit_release(extra)
    assert_receive {:vortex_reply, ^limiter, {:ok, next}}
    assert Native.limiter_stats(limiter) == {2, 1}
    assert {:error, :busy} = ask.(self())
    for permit <- [first, next], do: Native.permit_release(permit)
  end

  test "G4 a caller killed mid-request releases its session slot", %{path: path} do
    {:ok, session} = Session.new(max_active_jobs: 1)
    file = Vortex.open!(path, session: session)
    Barrier.arm(:first_poll)
    caller = spawn(fn -> Vortex.read(file) end)
    gate = Barrier.await(:first_poll)
    Process.exit(caller, :kill)
    Barrier.release(gate)
    wait_for(fn -> match?({:ok, %{session: %{active_jobs: 0}}}, Session.metrics(session)) end)
    assert {:ok, _} = Vortex.read(file)
  end

  test "requests beyond a limit wait in order and nothing runs after their deadline", %{
    path: path
  } do
    {:ok, session} = Session.new(max_active_jobs: 1)
    file = Vortex.open!(path, session: session)
    Barrier.arm(:first_poll)
    blocked = Task.async(fn -> Vortex.read(file) end)
    gate = Barrier.await(:first_poll)

    waiting = for _ <- 1..20, do: Task.async(fn -> Vortex.read(file) end)
    wait_for(fn -> match?({:ok, %{session: %{queued_jobs: 20}}}, Session.metrics(session)) end)

    # A caller that exits leaves the queue, and a deadline that passes in it reports :busy.
    {:ok, abandoned} = Task.start(fn -> Vortex.read(file) end)
    wait_for(fn -> match?({:ok, %{session: %{queued_jobs: 21}}}, Session.metrics(session)) end)
    Process.exit(abandoned, :kill)
    wait_for(fn -> match?({:ok, %{session: %{queued_jobs: 20}}}, Session.metrics(session)) end)

    assert {:error, %Error{code: :busy, retryable: true, details: %{queued: true}}} =
             Vortex.read(file, timeout: 30)

    Barrier.release(gate)
    assert {:ok, _} = Task.await(blocked)
    assert Enum.all?(Task.await_many(waiting), &match?({:ok, _}, &1))

    assert {:ok, %{session: %{active_jobs: 0, queued_jobs: 0, busy_rejections: 1}}} =
             Session.metrics(session)

    assert Process.info(self(), :message_queue_len) == {:message_queue_len, 0}
  end

  test "a query with a limit leaves no place taken when it returns", %{dir: dir} do
    # The first two files have enough. The others take long, and start before that is known.
    for n <- 1..12 do
      ids = if n <= 2, do: Enum.map(1..100, &(n * 10 + &1)), else: Enum.to_list(1..100_000)
      path = Path.join(dir, "limited/#{100 + n}.vortex")
      File.mkdir_p!(Path.dirname(path))
      Vortex.write!(path, id: ids, text: Enum.map(ids, &"u#{&1}"))
    end

    for {active, concurrency} <- [{4, 4}, {8, 8}, {nil, 16}] do
      session = active && elem(Session.new(max_active_jobs: active, max_queued: 0), 1)

      dataset =
        Vortex.Dataset.open!(Path.join(dir, "limited"),
          session: session,
          concurrency: concurrency
        )

      slow = Vortex.filter(dataset, Vortex.Expr.matches(Vortex.Expr.col(:text), "^u[0-9]*$"))
      limited = Vortex.limit(slow, 150)
      {:ok, before} = Native.active_jobs()

      for _ <- 1..15, run <- [&Vortex.collect!/1, &Vortex.count!/1] do
        run.(limited)

        if session do
          assert {:ok, %{session: %{active_jobs: 0, queued_jobs: 0}}} = Session.metrics(session)
          # Needs all places of the session.
          assert Vortex.count!(Vortex.filter(dataset, Vortex.Expr.is_null(Vortex.Expr.col(:id)))) ==
                   0
        else
          assert {:ok, ^before} = Native.active_jobs()
        end
      end
    end

    refute_receive _, 50
  end

  test "the runtime queues beyond its job cap", %{path: path} do
    file = Vortex.open!(path)
    expected = file |> Vortex.read!() |> Array.to_list!()

    results =
      1..200
      |> Task.async_stream(fn _ -> Vortex.read(file) end, max_concurrency: 200)
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.all?(results, fn {:ok, array} -> Array.to_list!(array) == expected end)
    assert %{queued_jobs: 0, queue_capacity: 1024, worker_threads: workers} = Runtime.stats()
    assert workers in 1..8
  end

  test "G4 session close blocks new handles; existing leases continue", %{path: path, dir: dir} do
    {:ok, session} = Session.new()
    file = Vortex.open!(path, session: session)
    {:ok, cursor} = Vortex.Scan.cursor(Vortex.scan(file), batch_size: 1)
    :ok = Session.close(session)
    :ok = Session.close(session)

    assert {:error, %Error{code: :closed}} = Vortex.open(path, session: session)

    assert {:error, %Error{code: :closed}} =
             Writer.open(Path.join(dir, "w.vortex"), [{"id", :u64}], session: session)

    assert {:ok, _} = Vortex.read(file)
    assert {:ok, _} = Vortex.Cursor.next(cursor)
    assert {:error, %Error{code: :closed}} = Session.metrics(session)
  end

  test "G4 native counters track live resources until the final reference is dropped",
       %{path: path} do
    baseline = settle()
    parent = self()

    holder =
      spawn(fn ->
        file = Vortex.open!(path)
        array = Vortex.read!(file)
        child = Array.slice!(array, 1, 1)
        resident = Array.from_list!(Enum.to_list(1..1000), dtype: :u64)
        {:ok, cursor} = Vortex.Scan.cursor(Vortex.scan(file))
        send(parent, {:child, child})
        send(parent, {:held, Runtime.stats()})

        receive do
          :drop ->
            Vortex.Cursor.close(cursor)
            # Keep the parent array live until the holder is told to drop everything.
            Array.length(array) + Array.length(resident)
        end
      end)

    assert_receive {:child, child}
    assert_receive {:held, held}
    assert held.files == baseline.files + 1
    assert held.cursors == baseline.cursors + 1
    assert held.arrays == baseline.arrays + 3
    # Lazy file-backed arrays report no physical bytes until executed; resident arrays do.
    assert held.array_bytes >= baseline.array_bytes + 8000

    ref = Process.monitor(holder)
    send(holder, :drop)
    assert_receive {:DOWN, ^ref, :process, _, _}
    after_parent = settle()
    # Only the retained child remains once the holder's references are collected.
    assert after_parent.files == baseline.files
    assert after_parent.cursors == baseline.cursors
    assert after_parent.arrays == baseline.arrays + 1
    assert Array.to_list!(child) == [%{"id" => 2}]

    child = nil
    _ = child
    final = settle()
    assert final.arrays == baseline.arrays
    assert final.active_jobs == 0
  end

  test "G4 application restart keeps old handles usable", %{path: path} do
    file = Vortex.open!(path)
    array = Vortex.read!(file)
    :ok = Application.stop(:vortex)
    {:ok, _} = Application.ensure_all_started(:vortex)
    assert {:ok, again} = Vortex.read(file)
    assert Array.to_list!(again) == Array.to_list!(array)
    assert Runtime.stats().active_jobs == 0
  end

  test "G4 native work does not starve a BEAM heartbeat" do
    :rand.seed(:exsss, {20_261_220, 1, 2})

    {samples, p99, max_late} =
      measure_heartbeat(fn ->
        ids = Enum.to_list(1..300_000)
        table = Array.from_columns!([{"id", ids}, {"s", Enum.map(ids, &"v#{&1}")}])

        for _ <- 1..3 do
          {:ok, _} = Array.to_columns(table)
          {:ok, _} = Array.take(table, Enum.take_random(0..299_999, 50_000))
          {:ok, _} = Array.to_binary(table)
        end
      end)

    # Generous bound for shared machines; controlled nonsaturated runs target < 10 ms added p99.
    assert samples > 0
    assert p99 < 50, "p99 heartbeat lateness #{p99} ms (max=#{max_late} ms, samples=#{samples})"
    IO.puts("\nheartbeat samples=#{samples} p99=#{p99}ms max=#{max_late}ms")
  end

  test "M0 isolated phases do not starve a BEAM heartbeat" do
    # Precompute fixtures outside timed regions so each phase is attributed independently.
    ids = Enum.to_list(1..300_000)
    strings = Enum.map(ids, &"v#{&1}")
    table = Array.from_columns!([{"id", ids}, {"s", strings}])
    :rand.seed(:exsss, {20_261_220, 1, 2})
    indices = Enum.take_random(0..299_999, 50_000)

    phases = [
      {:idle, fn -> Process.sleep(250) end},
      {:fixture_only,
       fn ->
         xs = Enum.to_list(1..300_000)
         _ = Enum.map(xs, &"v#{&1}")
       end},
      {:from_columns, fn -> Array.from_columns!([{"id", ids}, {"s", strings}]) end},
      {:to_columns, fn -> {:ok, _} = Array.to_columns(table) end},
      {:random_indices, fn -> _ = Enum.take_random(0..299_999, 50_000) end},
      {:array_take, fn -> {:ok, _} = Array.take(table, indices) end},
      {:to_binary, fn -> {:ok, _} = Array.to_binary(table) end}
    ]

    for {phase, fun} <- phases do
      {samples, p99, max_late} =
        measure_heartbeat(fn -> run_for_at_least(fun, 100) end)

      assert samples >= 5, "#{phase}: too few heartbeat samples (#{samples})"

      assert p99 < 50,
             "#{phase}: p99 heartbeat lateness #{p99} ms (max=#{max_late} ms, samples=#{samples})"
    end
  end

  defp run_for_at_least(fun, min_ms) do
    deadline = System.monotonic_time(:millisecond) + min_ms
    run_until(fun, deadline)
  end

  defp run_until(fun, deadline) do
    fun.()
    if System.monotonic_time(:millisecond) < deadline, do: run_until(fun, deadline)
  end

  test "M0 heartbeat counts a missed tick when it receives stop before the timeout" do
    send(self(), :stop)
    heartbeat(self(), System.monotonic_time(:millisecond) - 80, [])
    assert_receive {:lateness, [late]}
    assert late >= 70
  end

  test "M0 short heartbeat samples include their worst stall in p99" do
    assert heartbeat_percentiles([0, 0, 0, 0, 131]) == {5, 131, 131}
  end

  defp measure_heartbeat(fun) do
    parent = self()

    monitor =
      spawn_link(fn ->
        started = System.monotonic_time(:millisecond)
        send(parent, {:monitor_ready, self()})
        heartbeat(parent, started, [])
      end)

    assert_receive {:monitor_ready, ^monitor}, 1_000

    try do
      fun.()
    after
      send(monitor, :stop)
    end

    assert_receive {:lateness, lateness}, 5_000
    heartbeat_percentiles(lateness)
  end

  defp heartbeat_percentiles(lateness) do
    sorted = Enum.sort(lateness)
    count = length(sorted)
    p99 = if count == 0, do: 0, else: Enum.at(sorted, ceil(count * 0.99) - 1)
    {count, p99, List.last(sorted) || 0}
  end

  defp heartbeat(parent, expected, acc) do
    receive do
      :stop ->
        now = System.monotonic_time(:millisecond)
        samples = if now - expected >= 10, do: [now - expected - 10 | acc], else: acc
        send(parent, {:lateness, samples})
    after
      10 ->
        now = System.monotonic_time(:millisecond)
        heartbeat(parent, now, [max(now - expected - 10, 0) | acc])
    end
  end

  defp settle do
    :erlang.garbage_collect()
    for pid <- Process.list(), do: :erlang.garbage_collect(pid)
    Process.sleep(20)
    Runtime.stats()
  end

  defp wait_for(fun, attempts \\ 200) do
    cond do
      fun.() -> :ok
      attempts == 0 -> flunk("condition not reached")
      true -> Process.sleep(10) && wait_for(fun, attempts - 1)
    end
  end
end
