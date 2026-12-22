defmodule Vortex.DeadlineTest do
  # Not async: the slow steps are armed for the whole VM.
  use ExUnit.Case, async: false

  require Vortex
  alias Vortex.{Array, Dataset, Error, Native, Runtime, Session}
  alias Vortex.Test.Barrier

  @moduletag :tmp_dir
  # Long enough for a busy machine to reach the step that is armed, which then lasts until the end
  # of it. Another such time would show as twice as long.
  @timeout 1_000
  @late 1_800

  setup %{tmp_dir: dir} do
    reset = fn ->
      Barrier.reset()
      {:ok, :ok} = Native.test_fault_reset()
    end

    reset.()
    on_exit(reset)

    files =
      for n <- 1..3 do
        path = Path.join(dir, "#{n}.vortex")
        Vortex.write!(path, id: Enum.to_list(1..100), key: List.duplicate(n, 100))
        path
      end

    %{
      single: Vortex.open!(hd(files)),
      dataset: Dataset.open!(files, concurrency: 2),
      files: files
    }
  end

  defp slow(step), do: {:ok, :ok} = Native.test_fault_arm(step)

  # The operation ends with one deadline: not early, and not after a second one.
  defp assert_times_out(operation, code, run) do
    started = System.monotonic_time(:millisecond)
    result = run.(timeout: @timeout)
    took = System.monotonic_time(:millisecond) - started
    assert {:error, %Error{code: ^code, operation: ^operation, retryable: true}} = result
    assert took in (@timeout - 5)..@late
    assert_clean()
  end

  defp assert_clean do
    refute_received _

    drained =
      Enum.find_value(1..300, fn _ ->
        stats = Runtime.stats()
        workers = Task.Supervisor.children(Vortex.RequestSupervisor)
        idle? = {stats.active_jobs, stats.queued_jobs, stats.jobs, workers} == {0, 0, 0, []}
        :erlang.garbage_collect()
        idle? || (Process.sleep(10) && nil)
      end)

    assert drained, inspect(Runtime.stats())
  end

  describe "one deadline covers" do
    test "reading a file and a dataset", %{single: single, dataset: dataset} do
      for source <- [single, dataset],
          {operation, run} <- [
            sum: &Vortex.sum(source, :id, &1),
            top: &Vortex.top(source, 5, :id, &1),
            group_by: &Vortex.group_by(source, :key, [n: :count], &1),
            aggregate: &Vortex.aggregate(source, [n: {:count_distinct, :id}], &1)
          ] do
        slow(:slow_batch)
        assert_times_out(operation, :timeout, run)
      end
    end

    test "merging the results of files", %{dataset: dataset} do
      for {operation, run} <- [
            top: &Vortex.top(dataset, 5, :id, &1),
            group_by: &Vortex.group_by(dataset, :key, [n: :count], &1),
            aggregate: &Vortex.aggregate(dataset, [m: {:median, :id}], &1)
          ] do
        slow(:slow_merge)
        assert_times_out(operation, :timeout, run)
      end
    end

    test "building the result", %{single: single, dataset: dataset} do
      for source <- [single, dataset],
          {operation, run} <- [
            top: &Vortex.top(source, 5, :id, &1),
            group_by: &Vortex.group_by(source, :key, [n: :count], &1),
            aggregate: &Vortex.aggregate(source, [n: :count], &1)
          ] do
        slow(:slow_finish)
        assert_times_out(operation, :timeout, run)
      end
    end

    test "sorting the groups", %{single: single, dataset: dataset} do
      for source <- [single, dataset] do
        slow(:slow_sort)

        assert_times_out(:sort, :timeout, fn opts ->
          Vortex.group_by(source, :id, [n: :count], [order_by: [desc: :id]] ++ opts)
        end)
      end
    end

    test "waiting for a session, which is named as such", %{files: files} do
      {:ok, session} = Session.new(max_active_jobs: 1)
      dataset = Dataset.open!(files, session: session)
      Barrier.arm(:first_poll)
      blocker = Task.async(fn -> Vortex.count(Vortex.open!(hd(files), session: session)) end)
      gate = Barrier.await(:first_poll)

      for {operation, run} <- [
            open: &Vortex.count(dataset, &1),
            open: &Vortex.collect(dataset, &1),
            open: &Vortex.top(dataset, 5, :id, &1)
          ] do
        started = System.monotonic_time(:millisecond)
        assert {:error, error} = run.(timeout: 200)
        assert %Error{code: :busy, operation: ^operation, details: %{queued: true}} = error
        assert System.monotonic_time(:millisecond) - started < 1_000
      end

      Barrier.release(gate)
      assert {:ok, 100} = Task.await(blocker)
      assert {:ok, 300} = Vortex.count(dataset)
      assert_clean()
    end

    test "opening the files of a dataset", %{dataset: dataset} do
      for run <- [&Vortex.count(dataset, &1), &Vortex.sum(dataset, :id, &1)] do
        # The first native job of a query opens a file.
        Barrier.arm(:first_poll)
        assert {:error, %Error{code: :timeout, operation: :open}} = run.(timeout: 200)
        Barrier.release(Barrier.await(:first_poll, 0))
        assert_clean()
      end
    end

    test "a query with a limit, which reads one file after the other", %{dataset: dataset} do
      query = Vortex.limit(dataset, 250)
      slow(:slow_batch)
      assert_times_out(:sum, :timeout, &Vortex.sum(query, :id, &1))
      assert Vortex.sum!(query, :id) == 2 * 5_050 + Enum.sum(1..50)
    end
  end

  test "work stops at the deadline, not when it would have finished", %{dataset: dataset} do
    timeouts = Runtime.stats().timeouts

    for _ <- 1..20 do
      slow(:slow_batch)
      assert {:error, %Error{code: :timeout}} = Vortex.top(dataset, 5, :id, timeout: 60)
      # A retry with enough time works, and nothing of the last attempt gets in its way.
      assert {:ok, best} = Vortex.top(dataset, 5, :id, timeout: 30_000)
      assert Array.length(best) == 5
    end

    assert Runtime.stats().timeouts >= timeouts + 20
    assert_clean()
  end

  test "work stops when its caller dies", %{dataset: dataset} do
    slow(:slow_batch)
    cancelled = Runtime.stats().cancellations
    caller = spawn(fn -> Vortex.top(dataset, 5, :id, timeout: 60_000) end)

    assert Enum.find_value(1..500, fn _ ->
             Runtime.stats().active_jobs > 0 || (Process.sleep(2) && nil)
           end)

    # Without this the step would last a minute.
    Process.sleep(50)
    Process.exit(caller, :kill)
    assert_clean()
    assert Runtime.stats().cancellations > cancelled
  end

  test "a stream has one deadline for each batch, however many files it goes through", context do
    %{dataset: dataset} = context
    none_before = Vortex.filter(dataset, Vortex.expr(key == 3))
    assert [%Array{}] = none_before |> Vortex.stream!(timeout: 5_000) |> Enum.to_list()

    # The demand opens the first file and then waits for its rows.
    Barrier.arm(:first_poll)
    started = System.monotonic_time(:millisecond)

    assert_raise Error, ~r/deadline/, fn ->
      none_before |> Vortex.stream!(timeout: 300) |> Enum.to_list()
    end

    assert System.monotonic_time(:millisecond) - started < 1_200
    Barrier.release(Barrier.await(:first_poll, 0))
    assert_clean()
  end

  test "encoding a dataset opens its first file within the timeout", %{dataset: dataset} do
    for encode <- [&Vortex.Arrow.to_ipc_stream!/2, &Vortex.IPC.to_stream!/2] do
      Barrier.arm(:first_poll)
      started = System.monotonic_time(:millisecond)

      assert_raise Error, ~r/deadline/, fn ->
        dataset |> Vortex.scan() |> encode.(timeout: 200) |> Stream.run()
      end

      assert System.monotonic_time(:millisecond) - started < 1_500
      Barrier.release(Barrier.await(:first_poll, 0))
      assert_clean()
    end
  end

  test "the time that a consumer takes does not count", %{dataset: dataset} do
    assert dataset
           |> Vortex.stream!(timeout: 400, batch_size: 50)
           |> Enum.map(fn batch ->
             Process.sleep(120)
             Array.length(batch)
           end)
           |> Enum.sum() == 300

    assert_raise Error, ~r/deadline/, fn ->
      dataset
      |> Vortex.stream!(total_timeout: 300, batch_size: 50)
      |> Enum.each(fn _ -> Process.sleep(120) end)
    end

    assert_clean()
  end
end
