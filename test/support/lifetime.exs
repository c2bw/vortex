defmodule Vortex.Test.Lifetime do
  @moduledoc false
  # Scenarios for `Vortex.LifetimeTest`, which runs each in a VM of its own. The counters then
  # count nothing else, and nothing here collects garbage in other processes: what a process
  # holds goes when it ends.
  import ExUnit.Assertions
  require Vortex
  alias Vortex.{Array, Cursor, Dataset, Error, Runtime, Scan, Storage, Writer}

  @idle %{
    active_jobs: 0,
    queued_jobs: 0,
    jobs: 0,
    files: 0,
    arrays: 0,
    plans: 0,
    cursors: 0,
    writers: 0,
    stages: 0,
    storage_clients: 0,
    pending_cleanup: 0,
    prefetch_workers: 0
  }

  # Runs `fun` in a process and waits for its end, so that all it held is released.
  defp owned(fun) do
    parent = self()
    {pid, monitor} = spawn_monitor(fn -> send(parent, {self(), fun.()}) end)

    receive do
      {:DOWN, ^monitor, _, _, reason} -> assert reason == :normal
    after
      30_000 -> flunk("the owner did not end")
    end

    assert_receive {^pid, result}
    result
  end

  defp eventually(fun, tries \\ 500) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("still #{inspect(Runtime.stats())}")
      true -> Process.sleep(10) && eventually(fun, tries - 1)
    end
  end

  defp assert_idle, do: eventually(fn -> Map.take(Runtime.stats(), Map.keys(@idle)) == @idle end)
  defp descriptors, do: length(File.ls!("/proc/self/fd"))

  defp table(rows) do
    ids = Enum.to_list(1..rows)
    Array.from_columns!(id: ids, text: Enum.map(ids, &"a text that is not stored inline #{&1}"))
  end

  defp write(dir, name, rows, opts \\ []) do
    path = Path.join(dir, name)
    owned(fn -> Vortex.write!(path, table(rows), [durability: :none] ++ opts) end)
    path
  end

  # Reading a column of many chunks takes milliseconds on a normal scheduler, after which the
  # thread gives up its memory. It must be able to allocate again.
  def slow_calls(_dir) do
    1 = System.schedulers_online()
    part = Array.from_columns!(id: [1, 2])
    table = Array.concat!(List.duplicate(part, 20_000))

    for _ <- 1..20 do
      40_000 = Array.length(Array.child!(table, "id"))
      2 = Array.length(Array.slice!(table, 39_998, 2))
    end

    :ok
  end

  def parents_and_children(_dir) do
    parent = self()

    # The process that has the table ends while another keeps a column of a slice of it.
    keeper =
      spawn_link(fn ->
        receive do
          {:keep, child} ->
            send(parent, :kept)
            receive do: (:check -> send(parent, {:child, Array.to_list!(child)}))
            receive do: (:stop -> :ok)
        end
      end)

    owned(fn ->
      send(keeper, {:keep, table(5_000) |> Array.slice!(100, 3) |> Array.child!("id")})
      receive do: (:kept -> :ok), after: (0 -> :ok)
    end)

    assert_receive :kept
    # Only the child is left, and its values are intact.
    eventually(fn -> Runtime.stats().arrays == 1 end)
    send(keeper, :check)
    assert_receive {:child, [101, 102, 103]}
    send(keeper, :stop)
    assert_idle()

    # And the other way round: children go first.
    owned(fn ->
      whole = table(1_000)
      for n <- 1..200, do: owned(fn -> whole |> Array.slice!(n, 10) |> Array.child!("text") end)
      eventually(fn -> Runtime.stats().arrays < 20 end)
      assert Array.length(whole) == 1_000
      assert Array.at!(whole, 999)["id"] == 1_000
    end)

    assert_idle()
  end

  def closed_files(dir) do
    path = write(dir, "a.vortex", 20_000, chunk_rows: 1_000)
    before = descriptors()

    owned(fn ->
      file = Vortex.open!(path)
      kept = Vortex.take!(file, [7, 19_999])
      [batch] = file |> Vortex.stream!(batch_size: 100) |> Enum.take(1)
      {:ok, cursor} = Scan.cursor(Vortex.scan(file), batch_size: 100)
      {:ok, _} = Cursor.next(cursor)
      :ok = Vortex.close(file)
      assert {:error, %Error{code: :closed}} = Vortex.read(file)
      # What was read stays, and an open cursor goes on.
      assert %{"id" => [8, 20_000]} = Array.to_columns!(kept)
      assert Array.length(batch) == 100
      assert {:ok, next} = Cursor.next(cursor)
      assert Array.at!(next, 0)["id"] == 101
      :ok = Cursor.close(cursor)
      eventually(fn -> descriptors() <= before end)
    end)

    assert_idle()
  end

  def dead_producer(dir) do
    path = Path.join(dir, "never.vortex")
    parent = self()

    for _ <- 1..20 do
      producer =
        spawn(fn ->
          batches =
            Stream.repeatedly(fn ->
              send(parent, :produced)
              table(500)
            end)

          Writer.write_stream(path, batches, schema: [id: :i64, text: :utf8], durability: :none)
        end)

      for _ <- 1..3, do: assert_receive(:produced, 5_000)
      Process.exit(producer, :kill)
      flush(:produced)
    end

    eventually(fn -> File.ls!(dir) == [] end)
    assert_idle()
  end

  defp flush(message) do
    receive do
      ^message -> flush(message)
    after
      20 -> :ok
    end
  end

  def dead_consumers(dir) do
    for n <- 1..12, do: write(dir, "#{n + 10}.vortex", 5_000, chunk_rows: 500)
    before = descriptors()
    parent = self()

    # Killed, and stopped early, while the scan has several files open.
    for end_it <- [:kill, :halt], _ <- 1..20 do
      consumer =
        spawn(fn ->
          dir
          |> Dataset.open!(concurrency: 6)
          |> Vortex.filter(Vortex.expr(id > 10))
          |> Vortex.stream!(batch_size: 50, prefetch: 2)
          |> Enum.reduce_while(0, fn _, seen ->
            if seen == 3, do: send(parent, :reading)
            if seen == 3 and end_it == :kill, do: Process.sleep(:infinity)
            {if(seen == 3, do: :halt, else: :cont), seen + 1}
          end)
        end)

      monitor = Process.monitor(consumer)
      assert_receive :reading, 10_000
      if end_it == :kill, do: Process.exit(consumer, :kill)
      assert_receive {:DOWN, ^monitor, _, _, _}, 5_000
    end

    assert_idle()
    eventually(fn -> descriptors() <= before end)
  end

  def shared_binaries(_dir) do
    parent = self()
    data = for n <- 1..100_000, into: <<>>, do: <<n::64-native>>

    keeper =
      spawn_link(fn ->
        receive do
          {:keep, part} ->
            send(parent, :kept)
            receive do: (:check -> send(parent, {:part, :binary.copy(part)}))
        end
      end)

    owned(fn ->
      {:ok, shared} = data |> Array.from_buffer!(:u64) |> Vortex.ArrowView.values(800_000)
      send(keeper, {:keep, binary_part(shared, 8 * 50_000, 24)})
    end)

    # The array is gone and other work reuses free memory, but the binary keeps its own.
    assert_receive :kept
    eventually(fn -> Runtime.stats().arrays == 0 end)

    # The arrays stay in their processes: here they would live until this one collects garbage.
    for _ <- 1..20 do
      owned(fn ->
        Array.from_buffer!(:binary.copy(<<255>>, 800_000), :u64)
        :ok
      end)
    end

    send(keeper, :check)
    assert_receive {:part, <<50_001::64-native, 50_002::64-native, 50_003::64-native>>}
    assert_idle()
  end

  def restarts(dir) do
    path = write(dir, "a.vortex", 10_000)

    owned(fn ->
      file = Vortex.open!(path)

      for _ <- 1..5 do
        array = Vortex.read!(file)
        :ok = Application.stop(:vortex)
        # Values in memory need no processes.
        assert Array.at!(array, 9_999)["id"] == 10_000
        {:ok, _} = Application.ensure_all_started(:vortex)
        assert Vortex.count!(file) == 10_000
      end
    end)

    assert_idle()
  end

  # Many more callers than may run at once, half of which are killed at any moment.
  def saturation(dir) do
    path = write(dir, "a.vortex", 50_000)

    owned(fn ->
      file = Vortex.open!(path)

      callers =
        for n <- 1..200 do
          {n,
           spawn_monitor(fn ->
             exit({:done, Vortex.top(file, 10, [desc: :text], timeout: 60_000)})
           end)}
        end

      for {n, {pid, _}} <- callers, rem(n, 2) == 0 do
        if rem(n, 10) == 0, do: Process.sleep(1)
        Process.exit(pid, :kill)
      end

      for {n, {_, monitor}} <- callers do
        assert_receive {:DOWN, ^monitor, _, _, reason}, 60_000

        case reason do
          {:done, {:ok, best}} -> assert Array.length(best) == 10
          :killed -> assert rem(n, 2) == 0
        end
      end

      eventually(fn -> Runtime.stats().active_jobs == 0 end)
      assert Vortex.count!(file) == 50_000
    end)

    assert_idle()
  end

  def cancellations(dir) do
    path = write(dir, "a.vortex", 50_000, chunk_rows: 1_000)

    owned(fn ->
      file = Vortex.open!(path)

      for n <- 1..200 do
        {:ok, cursor} = Scan.cursor(Vortex.scan(file), batch_size: 500, prefetch: rem(n, 3))
        {:ok, _} = Cursor.next(cursor)
        # Read-ahead is at work, and at another place each time.
        for _ <- 1..rem(n * 7, 300)//1, do: :erlang.yield()

        # Only the owner may cancel.
        assert {:error, %Error{code: :not_owner}} =
                 Task.await(Task.async(fn -> Cursor.cancel(cursor) end))

        :ok = Cursor.cancel(cursor)
        assert read_out(cursor) in [:cancelled, :eof]
        refute_received {:vortex_reply, _, _}
      end

      assert Vortex.count!(file) == 50_000
    end)

    assert_idle()
  end

  defp read_out(cursor) do
    case Cursor.next(cursor) do
      {:ok, _} -> read_out(cursor)
      {:error, %Error{code: code}} -> code
      :eof -> :eof
    end
  end

  # A client is closed while files on it are read.
  def closed_clients(dir) do
    path = write(dir, "a.vortex", 20_000, chunk_rows: 500)
    server = Vortex.Test.RangeServer.start(File.read!(path))

    for n <- 1..10 do
      owned(fn ->
        {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 0)
        file = Vortex.open!(Storage.object(client, "a.vortex"))
        readers = for _ <- 1..4, do: Task.async(fn -> Vortex.sum(file, :id) end)
        for _ <- 1..(n * 50), do: :erlang.yield()
        :ok = Storage.close(client)

        for result <- Task.await_many(readers, 30_000) do
          case result do
            {:ok, 200_010_000} -> :ok
            {:error, %Error{code: code}} -> assert code == :closed
          end
        end

        assert {:error, %Error{code: :closed}} = Vortex.open(Storage.object(client, "a.vortex"))
      end)
    end

    Vortex.Test.RangeServer.stop(server)
    assert_idle()
  end

  # Free memory goes back to the system, also that of threads which have nothing more to do.
  def idle_memory(dir) do
    path = write(dir, "a.vortex", 100_000)
    whole = table(100_000)

    work = fn ->
      1..12
      |> Enum.map(fn _ ->
        Task.async(fn ->
          for _ <- 1..5 do
            Array.sort!(whole, :text)
            Array.to_binary!(whole)
            Vortex.with_file!(path, &Vortex.group_by!(&1, :text, n: :count))
          end

          :ok
        end)
      end)
      |> Task.await_many(120_000)
    end

    work.()
    busy = native_memory()
    Process.sleep(6_500)
    idle = native_memory()
    {busy, idle}
  end

  # Resident memory of the native allocator, in MiB. Linux names its mappings.
  defp native_memory do
    File.read!("/proc/self/smaps")
    |> String.split(~r/^(?=[0-9a-f]+-[0-9a-f]+ )/m, trim: true)
    |> Enum.filter(&String.contains?(&1, "mimalloc"))
    |> Enum.map(fn mapping ->
      [_, kb] = Regex.run(~r/^Rss:\s+(\d+)/m, mapping)
      String.to_integer(kb) / 1_024
    end)
    |> Enum.sum()
  end
end
