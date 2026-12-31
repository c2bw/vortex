defmodule Vortex.DurabilityTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Native, Writer}
  alias Vortex.Test.Barrier

  @schema [{"id", :u64}]

  setup do
    Native.test_fault_reset()
    Barrier.reset()

    dir =
      Path.join(
        System.tmp_dir!(),
        "vortex-durable-#{Base.encode16(:crypto.strong_rand_bytes(6))}"
      )

    File.mkdir!(dir)

    on_exit(fn ->
      Native.test_fault_reset()
      Barrier.reset()
      File.rm_rf!(dir)
    end)

    destination = Path.join(dir, "events.vortex")
    :ok = Vortex.write(destination, batch([1, 2, 3]))
    %{dir: dir, destination: destination, original: File.read!(destination)}
  end

  defp batch(ids), do: Array.from_columns!([{"id", ids}], schema: @schema)

  defp staging(dir), do: Path.wildcard(Path.join(dir, ".vortex-*"), match_dot: true)

  defp ids(path), do: Array.to_columns!(Vortex.read!(path))["id"]

  # Reads the file with the pinned Python implementation when one is configured.
  defp independent_ids(path) do
    case System.get_env("VORTEX_PYTHON") do
      nil ->
        :skipped

      python ->
        code =
          "import sys, vortex; print(vortex.open(sys.argv[1]).scan().read_all().to_arrow_array().field('id').to_pylist())"

        {out, 0} = System.cmd(python, ["-I", "-c", code, path])
        out |> String.trim() |> Code.eval_string() |> elem(0)
    end
  end

  defp settle(dir) do
    Enum.reduce_while(1..100, nil, fn _, _ ->
      if staging(dir) == [] and Native.runtime_stats().pending_cleanup == 0,
        do: {:halt, :ok},
        else: Process.sleep(10) && {:cont, nil}
    end)
  end

  for fault <- [:append, :footer, :close, :file_sync, :publish] do
    test "G5 #{fault} failure before publication keeps the previous destination",
         %{dir: dir, destination: destination, original: original} do
      {:ok, writer} = Writer.open(destination, @schema, overwrite: true)
      Native.test_fault_arm(unquote(fault))

      result =
        case Writer.append(writer, batch([7, 8])) do
          :ok -> Writer.finish(writer)
          error -> error
        end

      assert {:error, %Error{code: :io}} = result
      assert {:error, %Error{code: code}} = Writer.finish(writer)
      assert code in [:closed, :io]
      assert :ok = Writer.abort(writer)
      assert :ok = Writer.abort(writer)

      assert File.read!(destination) == original
      assert ids(destination) == [1, 2, 3]
      assert settle(dir) == :ok
    end
  end

  test "G5 directory sync failure reports publication with unknown durability",
       %{dir: dir, destination: destination} do
    {:ok, writer} = Writer.open(destination, @schema, overwrite: true)
    :ok = Writer.append(writer, batch([7, 8]))
    Native.test_fault_arm(:dir_sync)

    assert {:error, %Error{code: :commit_unknown, details: %{published: true, durable: :unknown}}} =
             Writer.finish(writer)

    assert {:error, %Error{code: :commit_unknown}} = Writer.finish(writer)
    assert :ok = Writer.abort(writer)
    assert ids(destination) == [7, 8]
    assert independent_ids(destination) in [[7, 8], :skipped]
    assert settle(dir) == :ok
  end

  test "a partitioned write removes a new file that could not be made durable", %{dir: dir} do
    base = Path.join(dir, "parts")
    # Both files are finished at the same time, and the error is that of the first.
    for _ <- 1..2, do: Native.test_fault_arm(:dir_sync)

    assert {:error, %Error{code: :io, details: %{published: false}} = error} =
             Vortex.write(base, [id: [1, 2], k: [1, 2]], partition_by: :k)

    assert error.source == Path.join(base, "k=1/part-0.vortex")
    assert base |> Path.join("**/*.vortex") |> Path.wildcard() == []
  end

  test "G5 create-only publication fails without replacing the destination",
       %{dir: dir, destination: destination, original: original} do
    {:ok, writer} = Writer.open(destination, @schema)
    :ok = Writer.append(writer, batch([9]))
    assert {:error, %Error{code: :already_exists}} = Writer.finish(writer)
    assert File.read!(destination) == original
    assert settle(dir) == :ok
  end

  test "G5 concurrent creators produce exactly one complete winner", %{dir: dir} do
    destination = Path.join(dir, "race.vortex")

    outcomes =
      1..8
      |> Enum.map(fn n -> Task.async(fn -> {n, Vortex.write(destination, batch([n, n]))} end) end)
      |> Task.await_many()

    winners = for {n, :ok} <- outcomes, do: n
    assert [winner] = winners

    assert Enum.all?(
             outcomes,
             &(match?({_, :ok}, &1) or match?({_, {:error, %Error{code: :already_exists}}}, &1))
           )

    assert ids(destination) == [winner, winner]
    assert settle(dir) == :ok
  end

  test "G5 a later batch with an invalid schema publishes nothing",
       %{dir: dir, destination: destination, original: original} do
    other = Array.from_columns!([{"id", ["x"]}])

    assert {:error, %Error{code: :schema_mismatch}} =
             Writer.write_stream(destination, [batch([5]), batch([6]), other], overwrite: true)

    assert File.read!(destination) == original
    assert settle(dir) == :ok
  end

  for stage <- [:first_poll, :publication] do
    test "G5 owner termination while finishing at #{stage}",
         %{dir: dir, destination: destination, original: original} do
      parent = self()

      owner =
        spawn(fn ->
          {:ok, writer} = Writer.open(destination, @schema, overwrite: true)
          :ok = Writer.append(writer, batch([4, 5]))
          send(parent, :appended)

          receive do
            :go -> Writer.finish(writer)
          end
        end)

      assert_receive :appended
      Barrier.arm(unquote(stage))
      send(owner, :go)
      gate = Barrier.await(unquote(stage))
      cancellations = Native.runtime_stats().cancellations
      Process.exit(owner, :kill)
      # Release only after the owner monitor has cancelled the parked job.
      wait_until(fn -> Native.runtime_stats().cancellations > cancellations end)
      Barrier.release(gate)
      assert settle(dir) == :ok

      case unquote(stage) do
        # Owner death before publication aborts: the previous file is untouched.
        :first_poll ->
          assert File.read!(destination) == original

        # Publication was already dispatched; it completes and is never rolled back.
        :publication ->
          wait = fn wait, n ->
            if ids(destination) == [4, 5] or n == 0,
              do: :ok,
              else:
                (
                  Process.sleep(10)
                  wait.(wait, n - 1)
                )
          end

          wait.(wait, 100)
          assert ids(destination) == [4, 5]
          assert independent_ids(destination) in [[4, 5], :skipped]
      end
    end
  end

  test "G5 owner termination while appending discards staging", %{
    dir: dir,
    destination: destination,
    original: original
  } do
    parent = self()
    Barrier.arm(:first_poll)

    owner =
      spawn(fn ->
        {:ok, writer} = Writer.open(destination, @schema, overwrite: true)
        send(parent, :opened)
        Writer.append(writer, batch([4, 5]))
      end)

    assert_receive :opened
    gate = Barrier.await(:first_poll)
    Process.exit(owner, :kill)
    Barrier.release(gate)
    assert settle(dir) == :ok
    assert File.read!(destination) == original
  end

  defp wait_until(fun, attempts \\ 500) do
    cond do
      fun.() -> :ok
      attempts == 0 -> flunk("condition not reached")
      true -> Process.sleep(2) && wait_until(fun, attempts - 1)
    end
  end
end
