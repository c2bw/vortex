defmodule Vortex.TakeBudgetTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Native}
  alias Vortex.Test.Barrier

  @big :binary.copy("x", 32 * 1024)

  setup do
    dir =
      Path.join(System.tmp_dir!(), "vortex-take-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    values = for i <- 0..99, do: if(i == 42, do: @big, else: "s#{i}")
    nulls = for i <- 0..99, do: if(rem(i, 7) == 0, do: nil, else: i)
    lists = for i <- 0..99, do: Enum.to_list(0..rem(i, 4))

    table =
      Array.from_columns!(
        [{"id", Enum.to_list(0..99)}, {"text", values}, {"maybe", nulls}, {"items", lists}],
        schema: [
          {"id", :u64},
          {"text", :utf8},
          {"maybe", {:nullable, :i64}},
          {"items", {:list, :i32}}
        ]
      )

    path = Path.join(dir, "take.vortex")
    :ok = Vortex.write(path, table)
    %{opened: Vortex.open!(path), table: table, dir: dir}
  end

  test "G1 a repeated large value is rejected by logical output size", %{opened: file} do
    indices = List.duplicate(42, 4096)

    assert {:ok, one} = Vortex.take(file, [42], max_rows: 4096, max_bytes: 1024 * 1024)
    assert [%{"id" => 42, "text" => @big}] = Array.to_rows!(one)

    assert {:error, %Error{code: :resource_limit}} =
             Vortex.take(file, indices, max_rows: 4096, max_bytes: 1024 * 1024)

    assert {:ok, many} = Vortex.take(file, indices, max_rows: 4096, max_bytes: 256 * 1024 * 1024)
    assert Array.length(many) == 4096

    assert {:ok, %{"id" => ids}} =
             Array.to_columns(Array.slice!(many, 4000, 96), max_bytes: 8 * 1024 * 1024)

    assert ids == List.duplicate(42, 96)
    assert {:ok, 0} = Vortex.Native.active_jobs()
  end

  test "G1 Array.take applies the same logical bound", %{table: table} do
    indices = List.duplicate(42, 4096)
    assert {:ok, _} = Array.take(table, [42], max_bytes: 1024 * 1024)

    assert {:error, %Error{code: :resource_limit}} =
             Array.take(table, indices, max_bytes: 1024 * 1024)

    assert {:ok, many} = Array.take(table, indices, max_bytes: 256 * 1024 * 1024)
    assert Array.length(many) == 4096
  end

  test "G1 order, multiplicity, nulls, nested lists, empty and invalid input", %{opened: file} do
    indices = [7, 3, 7, 0, 14, 99, 3, 1]

    assert {:ok, result} = Vortex.take(file, indices)
    rows = Array.to_rows!(result)
    assert Enum.map(rows, & &1["id"]) == indices
    assert Enum.map(rows, & &1["maybe"]) == [nil, 3, nil, nil, nil, 99, 3, 1]
    assert Enum.map(rows, & &1["items"]) == Enum.map(indices, &Enum.to_list(0..rem(&1, 4)))

    assert {:ok, empty} = Vortex.take(file, [])
    assert Array.length(empty) == 0
    assert Array.dtype(empty) == file.dtype

    assert {:error, %Error{code: :out_of_bounds}} = Vortex.take(file, [1, 100])
    assert {:error, %Error{code: :out_of_bounds}} = Vortex.take(file, [-1])

    assert {:error, %Error{code: :resource_limit}} = Vortex.take(file, indices, max_rows: 7)
  end

  test "ranges and binaries take the same rows as lists", %{opened: file, table: table} do
    {:ok, session} = Vortex.Session.new()
    session_file = Vortex.open!({:binary, Array.to_binary!(table)}, session: session)

    takes = [
      &Array.take(table, &1),
      &Vortex.take(file, &1),
      &Vortex.take(session_file, &1)
    ]

    for take <- takes do
      for range <- [2..5, 5..1//-2, 0..99//10, 5..1//1, 4..-1//-2, -1..-5//1] do
        {:ok, expected} = take.(Enum.to_list(range))
        assert {:ok, taken} = take.(range)
        assert Array.to_rows!(taken) == Array.to_rows!(expected)
      end

      {:ok, expected} = take.([7, 0, 7])
      assert {:ok, taken} = take.(<<7::little-64, 0::little-64, 7::little-64>>)
      assert Array.to_rows!(taken) == Array.to_rows!(expected)

      for invalid <- [95..100, -1..2, 2..-1//-1, <<100::little-64>>, <<1, 2, 3>>] do
        assert {:error, %Error{code: :out_of_bounds, operation: :take}} = take.(invalid)
      end

      assert {:error, %Error{code: :resource_limit}} = take.(0..10_000_000_000)
    end
  end

  test "M2 logical byte boundary is exact for both public take routes", %{dir: dir} do
    table =
      Array.from_columns!([{"text", ["", @big, nil]}], schema: [{"text", {:nullable, :utf8}}])

    path = Path.join(dir, "boundary.vortex")
    :ok = Vortex.write(path, table)
    indices = [1, 0, 1, 2, 1]
    required = 3 * byte_size(@big)

    Vortex.with_file!(path, fn file ->
      for take <- [&Array.take(table, &1, &2), &Vortex.take(file, &1, &2)] do
        assert {:error, %Error{code: :resource_limit}} = take.(indices, max_bytes: required - 1)

        for cap <- [required, required + 1] do
          assert {:ok, result} = take.(indices, max_bytes: cap)
          assert %{"text" => [@big, "", @big, nil, @big]} = Array.to_columns!(result)
        end
      end
    end)
  end

  test "M2 unsorted take fits its index budget at exactly 24 bytes per position", %{dir: dir} do
    table = Array.from_columns!([{"id", [0, 1, 2, 3]}], schema: [{"id", :u64}])
    path = Path.join(dir, "index-budget.vortex")
    :ok = Vortex.write(path, table)
    indices = [3, 0, 3, 1, 2]
    required = 24 * length(indices)

    Vortex.with_file!(path, fn file ->
      for take <- [&Array.take(table, &1, &2), &Vortex.take(file, &1, &2)] do
        assert {:error, %Error{code: :resource_limit}} = take.(indices, max_bytes: required - 1)
        assert {:ok, result} = take.(indices, max_bytes: required)
        assert %{"id" => ^indices} = Array.to_columns!(result)
      end
    end)
  end

  test "M2 parent validity and sliced nested values follow requested order", %{dir: dir} do
    dtype = {:nullable, {:struct, [{"text", :utf8}, {"items", {:list, {:nullable, :i32}}}]}}

    values =
      for i <- 0..1_024 do
        case rem(i, 5) do
          0 -> nil
          1 -> %{"text" => "", "items" => []}
          _ -> %{"text" => "value-#{i}-λ", "items" => [i, nil, -i]}
        end
      end

    table = Array.from_columns!([{"nested", values}], schema: [{"nested", dtype}])
    sliced = Array.slice!(table, 3, 1_000)
    expected = Enum.slice(values, 3, 1_000)
    path = Path.join(dir, "nested.vortex")
    :ok = Vortex.write(path, sliced, chunk_rows: 128)

    Vortex.with_file!(path, fn file ->
      for indices <- [[], [0, 3, 6, 9, 999], [999, 9, 6, 3, 0], [999, 2, 0, 2, 3, 999]] do
        wanted = Enum.map(indices, &Enum.at(expected, &1))
        assert {:ok, from_array} = Array.take(sliced, indices)
        assert {:ok, from_file} = Vortex.take(file, indices)
        assert %{"nested" => ^wanted} = Array.to_columns!(from_array)
        assert %{"nested" => ^wanted} = Array.to_columns!(from_file)
      end
    end)
  end

  test "M2 caller death cancels a prepared take and drains the native job", %{opened: file} do
    on_exit(&Barrier.reset/0)
    Barrier.reset()
    Barrier.arm(:first_poll)
    {owner, monitor} = spawn_monitor(fn -> Vortex.take(file, [42, 0, 42]) end)
    gate = Barrier.await(:first_poll)
    assert {:ok, 1} = Native.active_jobs()
    Process.exit(owner, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^owner, :killed}, 5_000
    wait_for_drain(System.monotonic_time(:millisecond) + 5_000)
    Barrier.release(gate)
  end

  defp wait_for_drain(deadline) do
    case Native.active_jobs() do
      {:ok, 0} ->
        :ok

      {:ok, _} ->
        assert System.monotonic_time(:millisecond) < deadline
        Process.sleep(5)
        wait_for_drain(deadline)
    end
  end
end
