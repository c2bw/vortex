defmodule Vortex.WindowTest do
  use ExUnit.Case, async: true

  alias Vortex.Window

  test "gives results in order, whatever finishes first" do
    for most <- [1, 2, 7, 16] do
      work = fn n ->
        if rem(n, 5) == 0, do: Process.sleep(3)
        n * n
      end

      assert 1..60 |> Enum.to_list() |> Window.stream(most, work) |> Enum.to_list() ==
               Enum.map(1..60, &(&1 * &1))
    end

    assert [] |> Window.stream(4, & &1) |> Enum.to_list() == []
  end

  test "runs no more than allowed, and does not run ahead of a slow item" do
    parent = self()
    running = :atomics.new(1, [])

    reader =
      Task.async(fn ->
        1..100
        |> Enum.to_list()
        |> Window.stream(3, fn n ->
          send(parent, {:started, n, :atomics.add_get(running, 1, 1)})

          if n == 1 do
            send(parent, {:first, self()})
            receive do: (:go -> :ok)
          end

          :atomics.sub(running, 1, 1)
          n
        end)
        |> Enum.to_list()
      end)

    assert_receive {:first, first}
    # Twice as many as may run, the slow one included.
    for n <- 1..6, do: assert_receive({:started, ^n, _})
    refute_receive {:started, _, _}, 100
    send(first, :go)
    assert Task.await(reader) == Enum.to_list(1..100)

    for _ <- 1..94 do
      assert_receive {:started, _, count}
      assert count <= 3
    end
  end

  test "starts few at first when asked, and more with each result" do
    started = :counters.new(1, [])

    work = fn n ->
      :counters.add(started, 1, 1)
      n
    end

    # After each result, how many may have started: those returned and the window ahead of them.
    seen =
      1..60
      |> Enum.to_list()
      |> Window.stream(4, work, 2)
      |> Enum.map(fn n ->
        Process.sleep(2)
        {n, :counters.get(started, 1)}
      end)

    assert Enum.map(seen, &elem(&1, 0)) == Enum.to_list(1..60)
    for {{n, count}, most} <- Enum.zip(seen, [2, 5, 10, 11, 12]), do: assert(count in n..most)

    assert 1..9 |> Enum.to_list() |> Window.stream(1, & &1, 2) |> Enum.to_list() == [
             1,
             2,
             3,
             4,
             5,
             6,
             7,
             8,
             9
           ]
  end

  test "raises an exception in place of the result and leaves nothing behind" do
    Process.flag(:trap_exit, true)
    parent = self()

    work = fn n ->
      send(parent, {:worker, self()})
      if n == 3, do: raise(ArgumentError, "item #{n}")
      if n > 3, do: Process.sleep(:infinity)
      n
    end

    assert_raise ArgumentError, "item 3", fn ->
      [1, 2, 3, 4, 5, 6] |> Window.stream(4, work) |> Enum.each(&send(parent, {:got, &1}))
    end

    assert_received {:got, 1}
    assert_received {:got, 2}
    assert_no_workers()
  end

  test "stops the others when the reader stops early" do
    Process.flag(:trap_exit, true)
    parent = self()

    work = fn n ->
      send(parent, {:worker, self()})
      if n > 2, do: Process.sleep(:infinity)
      n
    end

    assert [1, 2, 3, 4, 5, 6] |> Window.stream(3, work) |> Enum.take(2) == [1, 2]
    assert_no_workers()
  end

  test "stops with the process that reads it" do
    parent = self()

    reader =
      spawn(fn ->
        [1, 2, 3]
        |> Window.stream(3, fn _ ->
          send(parent, {:worker, self()})
          Process.sleep(:infinity)
        end)
        |> Stream.run()
      end)

    workers =
      for _ <- 1..3 do
        assert_receive {:worker, pid}
        pid
      end

    monitors = Enum.map(workers, &Process.monitor/1)
    Process.exit(reader, :kill)
    for monitor <- monitors, do: assert_receive({:DOWN, ^monitor, _, _, _})
  end

  test "a worker that is killed ends the reader, as a linked task does" do
    Process.flag(:trap_exit, true)

    assert catch_exit(
             [1]
             |> Window.stream(2, fn _ -> Process.exit(self(), :kill) end)
             |> Enum.to_list()
           ) == :killed

    refute_received _
  end

  # Every worker is gone, and so are its messages.
  defp assert_no_workers do
    receive do
      {:worker, pid} ->
        refute Process.alive?(pid)
        assert_no_workers()
    after
      0 -> refute_received _
    end
  end
end
