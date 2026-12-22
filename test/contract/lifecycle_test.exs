defmodule Vortex.LifecycleTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Cursor, Error, Native, Writer}
  alias Vortex.Test.Barrier

  setup do
    Barrier.reset()

    dir =
      Path.join(System.tmp_dir!(), "vortex-life-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)

    on_exit(fn ->
      Barrier.reset()
      File.rm_rf!(dir)
    end)

    path = Path.join(dir, "events.vortex")
    rows = Array.from_columns!([{"id", Enum.to_list(1..4)}], schema: [{"id", :u64}])
    :ok = Vortex.write(path, rows)
    %{path: path, dir: dir}
  end

  defp drained do
    assert {:ok, 0} = Native.active_jobs()
    refute_received {:vortex_reply, _, _}
  end

  defp one_reply(job) do
    assert_receive {:vortex_reply, ^job, result}, 5_000
    refute_receive {:vortex_reply, ^job, _}, 50
    result
  end

  describe "G3 request outcome races" do
    test "success yields exactly one reply", %{path: path} do
      {:ok, job} = Native.file_open_path(path, self(), 5_000)
      assert {:ok, _file} = one_reply(job)
      drained()
    end

    test "a deadline that native code answers late is a timeout, not a cancellation", %{
      path: path
    } do
      file = Vortex.open!(path)
      Barrier.arm(:delivery)
      call = Task.async(fn -> Vortex.read(file, timeout: 50) end)
      gate = Barrier.await(:delivery)
      # Past the deadline and the grace period, when the caller cancels its own job.
      Process.sleep(50 + Vortex.Request.grace() + 100)
      Barrier.release(gate)
      assert {:error, %Error{code: :timeout, retryable: true}} = Task.await(call)
      drained()
    end

    test "explicit cancellation at first poll", %{path: path} do
      Barrier.arm(:first_poll)
      {:ok, job} = Native.file_open_path(path, self(), 5_000)
      gate = Barrier.await(:first_poll)
      Native.job_cancel(job)
      assert {:error, :cancelled} = one_reply(job)
      Barrier.release(gate)
      drained()
    end

    test "cancellation after the result is ready but before delivery wins", %{path: path} do
      Barrier.arm(:delivery)
      {:ok, job} = Native.file_open_path(path, self(), 5_000)
      gate = Barrier.await(:delivery)
      Native.job_cancel(job)
      Barrier.release(gate)
      assert {:error, :cancelled} = one_reply(job)
      drained()
    end

    test "cancellation after delivery is a no-op", %{path: path} do
      Barrier.arm(:teardown)
      {:ok, job} = Native.file_open_path(path, self(), 5_000)
      gate = Barrier.await(:teardown)
      assert {:ok, _} = one_reply(job)
      Native.job_cancel(job)
      Barrier.release(gate)
      refute_receive {:vortex_reply, ^job, _}, 50
      drained()
    end

    test "owner death at first poll cancels and releases the permit", %{path: path} do
      Barrier.arm(:first_poll)
      owner = spawn(fn -> Process.sleep(:infinity) end)
      {:ok, job} = Native.file_open_path(path, owner, 5_000)
      gate = Barrier.await(:first_poll)
      Process.exit(owner, :kill)
      assert {:error, :cancelled} = one_reply(job)
      Barrier.release(gate)
      drained()
    end

    test "reply process death leaves no stray reply and no permit", %{path: path} do
      Barrier.arm(:delivery)
      parent = self()

      caller =
        spawn(fn ->
          {:ok, job} = Native.file_open_path(path, parent, 5_000)
          send(parent, {:job, job})
          Process.sleep(:infinity)
        end)

      assert_receive {:job, _job}
      gate = Barrier.await(:delivery)
      Process.exit(caller, :kill)
      Barrier.release(gate)
      wait_drained()
      refute_received {:vortex_reply, _, _}
    end

    test "native timer fires while parked at first poll", %{path: path} do
      Barrier.arm(:first_poll)
      {:ok, job} = Native.file_open_path(path, self(), 30)
      gate = Barrier.await(:first_poll)
      assert {:error, :timeout} = one_reply(job)
      Barrier.release(gate)
      drained()
    end

    test "public call returns a result that raced its deadline", %{path: path} do
      Barrier.arm(:delivery)
      task = Task.async(fn -> Vortex.open(path, timeout: 50) end)
      gate = Barrier.await(:delivery)
      # The native result is already computed; delay delivery past the deadline but within
      # the bounded grace. The single terminal reply is still the public outcome.
      Process.sleep(80)
      Barrier.release(gate)
      assert {:ok, %Vortex.File{}} = Task.await(task)
      drained()
    end
  end

  describe "G3 deadlines" do
    test "composite read spends one budget across open and collect", %{path: path} do
      Barrier.arm(:first_poll)
      task = Task.async(fn -> Vortex.read(path, timeout: 400) end)
      gate = Barrier.await(:first_poll)
      Process.sleep(300)
      Barrier.arm(:first_poll)
      Barrier.release(gate)
      gate = Barrier.await(:first_poll)
      # Collect received at most ~100 ms; holding it for 200 ms must time out, whereas a
      # fresh 400 ms budget would have succeeded.
      Process.sleep(200)
      Barrier.release(gate)
      assert {:error, %Error{code: :timeout, operation: :collect}} = Task.await(task)
      wait_drained()
    end

    test "invalid timeouts are rejected before allocating a cursor or pulling input",
         %{path: path, dir: dir} do
      plan = Vortex.scan(Vortex.open!(path))
      assert_raise ArgumentError, fn -> Vortex.stream!(plan, timeout: 0) end
      assert_raise ArgumentError, fn -> Vortex.stream!(plan, total_timeout: -1) end
      assert_raise ArgumentError, fn -> Vortex.stream!(plan, batch_size: 0) end

      producer = Stream.map([1], fn _ -> send(self(), :pulled) end)

      assert_raise ArgumentError, fn ->
        Writer.write_stream(Path.join(dir, "x.vortex"), producer, timeout: 0)
      end

      refute_received :pulled
    end

    test "total_timeout bounds the whole enumeration", %{path: path} do
      plan = Vortex.scan(Vortex.open!(path))

      assert_raise Error, ~r/deadline/, fn ->
        plan
        |> Vortex.stream!(batch_size: 1, total_timeout: 20)
        |> Enum.each(fn _ -> Process.sleep(15) end)
      end

      wait_drained()
      assert 4 == plan |> Vortex.stream!(batch_size: 1) |> Enum.count()
    end

    test "a timed-out cursor never silently skips to the next row", %{path: path} do
      file = Vortex.open!(path)
      {:ok, cursor} = Vortex.Scan.cursor(Vortex.scan(file), batch_size: 1)

      # Only a batch that is not decoded yet runs a job, so time out the first one. The barrier
      # message reaches this process, the cursor owner, after `next` returns.
      Barrier.arm(:first_poll)
      result = Cursor.next(cursor, timeout: 30)
      gate = Barrier.await(:first_poll, 0)
      Barrier.release(gate)
      assert {:error, %Error{code: :timeout}} = result
      assert {:error, %Error{code: code}} = Cursor.next(cursor)
      assert code in [:cancelled, :closed]
      wait_drained()
    end
  end

  describe "G3 writer outcomes" do
    test "timeout before publication is a confirmed rollback", %{dir: dir} do
      destination = Path.join(dir, "rollback.vortex")
      {:ok, writer} = Writer.open(destination, [{"id", :u64}])
      :ok = Writer.append(writer, Array.from_columns!([{"id", [1]}], schema: [{"id", :u64}]))
      Barrier.arm(:first_poll)
      result = Writer.finish(writer, timeout: 30)
      Barrier.release(Barrier.await(:first_poll, 0))
      assert {:error, %Error{code: :timeout, details: %{published: false}}} = result
      refute File.exists?(destination)
      wait_drained()
      assert Path.wildcard(Path.join(dir, ".vortex-*")) == []
    end

    test "timeout during publication reports an unknown outcome, then the commit", %{dir: dir} do
      destination = Path.join(dir, "uncertain.vortex")
      parent = self()
      Barrier.arm(:publication)

      owner =
        spawn(fn ->
          {:ok, writer} = Writer.open(destination, [{"id", :u64}])

          :ok =
            Writer.append(writer, Array.from_columns!([{"id", [7, 8]}], schema: [{"id", :u64}]))

          send(parent, {:finish, Writer.finish(writer, timeout: 300)})

          receive do
            :again -> send(parent, {:again, finish_when_published(writer)})
          end
        end)

      gate = Barrier.await(:publication)
      assert_receive {:finish, result}, 5_000
      assert {:error, %Error{code: :commit_unknown, details: %{state: :publishing}}} = result
      Barrier.release(gate)
      wait_for(fn -> File.exists?(destination) end)
      send(owner, :again)
      assert_receive {:again, {:ok, %{rows: 2}}}, 5_000
      assert Array.to_columns!(Vortex.read!(destination)) == %{"id" => [7, 8]}
      wait_drained()
    end

    # The file is visible shortly before the writer records the outcome; until then it is busy.
    defp finish_when_published(writer) do
      case Writer.finish(writer) do
        {:error, %Error{code: :busy, retryable: true}} ->
          Process.sleep(5)
          finish_when_published(writer)

        result ->
          result
      end
    end

    test "producer exceptions run the input finalizer exactly once", %{dir: dir} do
      parent = self()

      source = fn fail_at ->
        Stream.resource(
          fn -> 0 end,
          fn
            ^fail_at -> raise "producer #{fail_at}"
            n -> {[Array.from_columns!([{"id", [n]}], schema: [{"id", :u64}])], n + 1}
          end,
          fn _ -> send(parent, :finalized) end
        )
      end

      for fail_at <- [0, 1, 3] do
        destination = Path.join(dir, "producer-#{fail_at}.vortex")

        assert_raise RuntimeError, "producer #{fail_at}", fn ->
          Writer.write_stream(destination, source.(fail_at))
        end

        assert_received :finalized
        refute_received :finalized
        refute File.exists?(destination)
      end

      wait_drained()
      Process.sleep(50)
      assert Path.wildcard(Path.join(dir, ".vortex-*")) == []
    end
  end

  defp wait_drained, do: wait_for(fn -> Native.active_jobs() == {:ok, 0} end)

  defp wait_for(fun, attempts \\ 200) do
    cond do
      fun.() -> :ok
      attempts == 0 -> flunk("condition not reached")
      true -> Process.sleep(10) && wait_for(fun, attempts - 1)
    end
  end
end
