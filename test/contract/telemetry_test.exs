defmodule Vortex.TelemetryTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Cursor, Error, Native, Session, Storage, Telemetry, Writer}
  alias Vortex.Test.{Barrier, RangeServer}

  setup do
    Barrier.reset()
    Native.test_fault_reset()

    dir =
      Path.join(System.tmp_dir!(), "vortex-tele-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir_p!(dir)

    id = {__MODULE__, make_ref()}
    all_events = Enum.map(Telemetry.events(), & &1.event)
    :ok = :telemetry.attach_many(id, all_events, &__MODULE__.handle_event/4, self())

    on_exit(fn ->
      :telemetry.detach(id)
      Barrier.reset()
      Native.test_fault_reset()
      File.rm_rf!(dir)
    end)

    %{dir: dir}
  end

  def handle_event(event, measurements, metadata, pid) do
    send(pid, {:telemetry_event, event, measurements, metadata})
  end

  defp drain_events(acc \\ []) do
    receive do
      {:telemetry_event, event, measurements, metadata} ->
        drain_events([{event, measurements, metadata} | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  test "K2 catalog declares event names, units and low-cardinality metadata keys" do
    catalog = Telemetry.events()
    names = Enum.map(catalog, & &1.event)

    for required <- [
          [:vortex, :open, :start],
          [:vortex, :open, :stop],
          [:vortex, :open, :exception],
          [:vortex, :scan, :start],
          [:vortex, :scan, :stop],
          [:vortex, :scan, :exception],
          [:vortex, :take, :start],
          [:vortex, :take, :stop],
          [:vortex, :take, :exception],
          [:vortex, :write, :start],
          [:vortex, :write, :stop],
          [:vortex, :write, :exception],
          [:vortex, :storage, :transfer],
          [:vortex, :runtime, :admission_rejected],
          [:vortex, :runtime, :cancelled],
          [:vortex, :runtime, :panic],
          [:vortex, :writer, :outcome]
        ] do
      assert required in names
    end

    for entry <- catalog do
      assert Enum.all?(Map.values(entry.measurements), &(&1 in [:native, :byte, :count]))
      assert Enum.all?(entry.metadata, &is_atom/1)
    end
  end

  test "a panic in the engine is an event and prints nothing", %{dir: dir} do
    path = Path.join(dir, "panic.vortex")
    Vortex.write!(path, id: [1])
    file = Vortex.open!(path)
    Native.take_panics()
    drain_events()
    {:ok, :ok} = Native.test_fault_arm(:task_panic)
    assert {:error, %Error{code: :internal}} = Vortex.read(file)

    assert [{%{count: 1}, %{operation: _, location: location}}] =
             for({[:vortex, :runtime, :panic], count, data} <- drain_events(), do: {count, data})

    assert location =~ ~r"^vortex_nif/src/request.rs:\d+$"
    assert Vortex.read!(file) |> Array.length() == 1
  end

  test "K2 storage transfer reports attempts, bytes transferred and cache hits" do
    schema = [{"id", :u64}]

    bytes =
      Array.from_columns!([{"id", Enum.to_list(0..65_535)}], schema: schema)
      |> Array.to_binary!(compression: :none, chunk_rows: 4096, chunk_bytes: 32_768)

    server = RangeServer.start(bytes)
    on_exit(fn -> RangeServer.stop(server) end)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 262_144)

    drain_events()
    file = Vortex.open!(Storage.object(client, "metrics.vortex"))
    open_events = drain_events()

    assert Enum.any?(open_events, fn
             {[:vortex, :storage, :transfer], %{attempts: a, bytes_transferred: b},
              %{backend: :http, operation: :open, outcome: :ok}} ->
               a >= 2 and b > 0

             _ ->
               false
           end)

    # First take fetches from server; second take hits cache.
    assert {:ok, _} = Vortex.take(file, [20_000])
    first_take = drain_events()

    assert Enum.any?(first_take, fn
             {[:vortex, :storage, :transfer], %{attempts: a, bytes_transferred: b, cache_hits: 0},
              %{backend: :http, operation: :take, outcome: :ok}} ->
               a >= 1 and b > 0

             _ ->
               false
           end)

    assert {:ok, _} = Vortex.take(file, [20_000])
    second_take = drain_events()

    assert Enum.any?(second_take, fn
             {[:vortex, :storage, :transfer], %{attempts: 0, bytes_transferred: 0, cache_hits: h},
              %{backend: :http, operation: :take, outcome: :ok}} ->
               h >= 1

             _ ->
               false
           end)

    :ok = Vortex.close(file)
    :ok = Storage.close(client)
  end

  test "K2 admission rejection and cancellation emit runtime telemetry", %{dir: dir} do
    path = Path.join(dir, "events.vortex")
    :ok = Vortex.write(path, Array.from_columns!([{"id", [1, 2, 3]}], schema: [{"id", :u64}]))

    {:ok, session} = Session.new(max_active_jobs: 1, max_queued: 0)
    file = Vortex.open!(path, session: session)

    drain_events()
    Barrier.arm(:first_poll)
    blocked = Task.async(fn -> Vortex.read(file) end)
    gate = Barrier.await(:first_poll)

    assert {:error, %Error{code: :busy}} = Vortex.read(file)
    Barrier.release(gate)
    assert {:ok, _} = Task.await(blocked)

    events = drain_events()

    assert Enum.any?(events, fn
             {[:vortex, :runtime, :admission_rejected], %{count: 1},
              %{operation: :collect, scope: :session}} ->
               true

             _ ->
               false
           end)

    # Explicit cursor cancellation emits :cancelled with reason: :explicit.
    {:ok, cursor} = Vortex.Scan.cursor(Vortex.scan(file), batch_size: 1)
    drain_events()
    assert :ok = Cursor.cancel(cursor)

    assert [
             {[:vortex, :runtime, :cancelled], %{count: 1},
              %{operation: :cursor, reason: :explicit}}
           ] = drain_events()

    :ok = Vortex.close(file)
    :ok = Session.close(session)
  end

  test "K2 writer outcomes cover committed, aborted, rolled_back, commit_unknown and failed", %{
    dir: dir
  } do
    schema = [{"id", :u64}]
    batch = Array.from_columns!([{"id", [1, 2]}], schema: schema)

    # 1. Committed
    dest1 = Path.join(dir, "ok.vortex")
    drain_events()
    {:ok, w1} = Writer.open(dest1, schema)
    :ok = Writer.append(w1, batch)
    assert {:ok, %{rows: 2}} = Writer.finish(w1)

    assert [
             {[:vortex, :writer, :outcome], %{duration: d, rows: 2, bytes_written: b},
              %{backend: :local, outcome: :committed, code: nil}}
           ] = drain_events()

    assert d >= 0 and b > 0

    # 2. Explicit abort
    dest2 = Path.join(dir, "aborted.vortex")
    {:ok, w2} = Writer.open(dest2, schema)
    drain_events()
    assert :ok = Writer.abort(w2)

    assert [
             {[:vortex, :writer, :outcome], %{duration: _},
              %{backend: :local, outcome: :aborted, code: nil}}
           ] = drain_events()

    # 3. Rolled back on pre-publication timeout (writer is owner-bound, so run in one task)
    dest3 = Path.join(dir, "rollback.vortex")
    parent = self()

    task =
      Task.async(fn ->
        {:ok, w3} = Writer.open(dest3, schema)
        :ok = Writer.append(w3, batch)
        send(parent, :ready_to_finish)
        receive do: (:go -> :ok)
        Writer.finish(w3, timeout: 30)
      end)

    assert_receive :ready_to_finish
    drain_events()
    Barrier.arm(:first_poll)
    send(task.pid, :go)
    gate = Barrier.await(:first_poll)
    assert {:error, %Error{code: :timeout, details: %{published: false}}} = Task.await(task)
    Barrier.release(gate)

    assert Enum.any?(drain_events(), fn
             {[:vortex, :writer, :outcome], %{duration: _},
              %{backend: :local, outcome: :rolled_back, code: :timeout}} ->
               true

             _ ->
               false
           end)

    # 4. Commit unknown on dir_sync failure
    dest4 = Path.join(dir, "unknown.vortex")
    {:ok, w4} = Writer.open(dest4, schema)
    :ok = Writer.append(w4, batch)
    drain_events()
    Native.test_fault_arm(:dir_sync)
    assert {:error, %Error{code: :commit_unknown}} = Writer.finish(w4)

    assert [
             {[:vortex, :writer, :outcome], %{duration: _},
              %{backend: :local, outcome: :commit_unknown, code: :commit_unknown}}
           ] = drain_events()

    # 5. Failed (create-only conflict)
    {:ok, w5} = Writer.open(dest1, schema)
    :ok = Writer.append(w5, batch)
    drain_events()
    assert {:error, %Error{code: :already_exists}} = Writer.finish(w5)

    assert [
             {[:vortex, :writer, :outcome], %{duration: _},
              %{backend: :local, outcome: :failed, code: :already_exists}}
           ] = drain_events()
  end

  test "K2 tagged errors and raised exceptions emit exactly one terminal event", %{dir: dir} do
    missing = Path.join(dir, "nope.vortex")

    # Tagged error -> exactly 1 :start and 1 :exception (0 :stop)
    drain_events()
    assert {:error, %Error{code: :not_found}} = Vortex.open(missing)
    events = drain_events()
    assert Enum.count(events, &match?({[:vortex, :open, :start], _, _}, &1)) == 1
    assert Enum.count(events, &match?({[:vortex, :open, :stop], _, _}, &1)) == 0

    assert Enum.count(
             events,
             &match?({[:vortex, :open, :exception], _, %{code: :not_found}}, &1)
           ) == 1

    # Raised exception via open! -> still exactly 1 :start and 1 :exception
    drain_events()

    assert_raise Vortex.Error, fn ->
      Vortex.open!(missing)
    end

    events = drain_events()
    assert Enum.count(events, &match?({[:vortex, :open, :start], _, _}, &1)) == 1
    assert Enum.count(events, &match?({[:vortex, :open, :stop], _, _}, &1)) == 0
    assert Enum.count(events, &match?({[:vortex, :open, :exception], _, _}, &1)) == 1

    # Raised exception inside Telemetry.span -> exactly 1 :start and 1 :exception
    drain_events()

    assert_raise RuntimeError, "boom", fn ->
      Telemetry.span(:write, :local, fn -> raise "boom" end)
    end

    events = drain_events()
    assert Enum.count(events, &match?({[:vortex, :write, :start], _, _}, &1)) == 1
    assert Enum.count(events, &match?({[:vortex, :write, :stop], _, _}, &1)) == 0

    assert Enum.count(
             events,
             &match?({[:vortex, :write, :exception], _, %{code: :internal}}, &1)
           ) == 1
  end

  test "K2 redaction: paths, object keys, credentials and row values never appear; per-row work uninstrumented",
       %{dir: dir} do
    sentinels = [
      "SECRET_PATH_987",
      "SECRET_KEY_654",
      "SECRET_VALUE_321",
      "SECRET_CRED_111",
      "secret_col_name"
    ]

    path = Path.join(dir, "SECRET_PATH_987.vortex")

    # 10,000 rows to verify per-row operations are NOT instrumented.
    rows =
      Array.from_columns!(
        [
          {"id", Enum.to_list(0..9_999)},
          {"secret_col_name", List.duplicate("SECRET_VALUE_321", 10_000)}
        ],
        schema: [{"id", :u64}, {"secret_col_name", :utf8}]
      )

    drain_events()
    :ok = Vortex.write(path, rows)
    data = Vortex.read!(path)
    _cols = Array.to_columns!(data)
    _first = Array.at!(data, 0)

    # Also exercise HTTP object key + secret-like token.
    server = RangeServer.start(File.read!(path))
    on_exit(fn -> RangeServer.stop(server) end)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true)
    remote = Vortex.open!(Storage.object(client, "SECRET_KEY_654/SECRET_CRED_111.vortex"))
    {:ok, _} = Vortex.take(remote, [0, 5000])
    :ok = Vortex.close(remote)
    :ok = Storage.close(client)

    events = drain_events()
    # One span per operation, never one per row. Other events are left out of the count, because
    # work that earlier tests abandoned may still report its end.
    starts = for {[:vortex, operation, :start], _, _} <- events, do: operation
    assert Enum.frequencies(starts) == %{write: 1, open: 2, scan: 1, take: 1}

    serialized = inspect(events, limit: :infinity, printable_limit: :infinity)

    for sentinel <- sentinels do
      refute serialized =~ sentinel, "telemetry leaked sentinel #{sentinel}: #{serialized}"
    end
  end
end
