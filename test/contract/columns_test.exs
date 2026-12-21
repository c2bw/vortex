defmodule Vortex.ColumnsTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Writer}

  # Test-only reference: the previous row-based implementation.
  defp reference_columns(array) do
    fields = Vortex.DType.fields(Array.dtype(array))
    rows = Array.to_rows!(array, max_bytes: 1024 * 1024 * 1024)

    Map.new(fields, fn {name, _} ->
      {name, Enum.map(rows, fn row -> row && Map.fetch!(row, name) end)}
    end)
  end

  defp assert_matches_reference(array) do
    assert {:ok, columns} = Array.to_columns(array)
    assert columns == reference_columns(array)
    columns
  end

  test "G2 nested, decimal, nullable and arbitrary field names match the row reference" do
    table =
      Array.from_columns!(
        [
          {"id", [1, 2, 3]},
          {"a.b with space", [[1, 2], [], [3]]},
          {"café ☕", ["x", nil, "z"]},
          {"amount", [150, -3, nil]},
          {"inner", [%{"k" => 1}, nil, %{"k" => nil}]}
        ],
        schema: [
          {"id", :u64},
          {"a.b with space", {:list, :i32}},
          {"café ☕", {:nullable, :utf8}},
          {"amount", {:nullable, {:decimal, 10, 2}}},
          {"inner", {:nullable, {:struct, [{"k", {:nullable, :i64}}]}}}
        ]
      )

    columns = assert_matches_reference(table)
    assert columns["inner"] == [%{"k" => 1}, nil, %{"k" => nil}]
    assert columns["amount"] == [Decimal.new("1.50"), Decimal.new("-0.03"), nil]
  end

  test "G2 sliced arrays honour parent validity and empty arrays keep columns" do
    dtype = {:nullable, {:struct, [{"a", :i32}, {"b", {:nullable, :utf8}}]}}

    parent =
      Array.from_list!([%{"a" => 1, "b" => "x"}, nil, %{"a" => 3, "b" => nil}, nil],
        dtype: dtype
      )

    assert {:ok, %{"a" => [nil, 3, nil], "b" => [nil, nil, nil]}} =
             Array.to_columns(Array.slice!(parent, 1, 3))

    assert {:ok, %{"a" => [], "b" => []}} = Array.to_columns(Array.slice!(parent, 4, 0))

    empty = Array.from_columns!([{"x", []}, {"y", []}], schema: [{"x", :u8}, {"y", :utf8}])
    assert {:ok, %{"x" => [], "y" => []}} = Array.to_columns(empty)
  end

  test "G2 chunk boundaries, column selection, budget and errors" do
    dir =
      Path.join(System.tmp_dir!(), "vortex-cols-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    path = Path.join(dir, "chunks.vortex")

    batches =
      for b <- 0..4 do
        ids = Enum.to_list((b * 1000)..(b * 1000 + 999))

        Array.from_columns!([{"id", ids}, {"s", Enum.map(ids, &"v#{&1}")}],
          schema: [{"id", :u64}, {"s", :utf8}]
        )
      end

    assert {:ok, _} = Writer.write_stream(path, batches)
    file = Vortex.open!(path)
    read = Vortex.read!(file)
    sliced = Array.slice!(read, 998, 2004)

    columns = assert_matches_reference(sliced)
    assert columns["id"] == Enum.to_list(998..3001)

    assert {:ok, only} = Array.to_columns(read, columns: ["s"])
    assert Map.keys(only) == ["s"]
    assert length(only["s"]) == 5000

    assert {:error, %Error{code: :schema_mismatch}} = Array.to_columns(read, columns: ["nope"])
    assert {:error, %Error{code: :schema_mismatch}} = Array.to_columns(read, columns: ["s", "s"])
    assert {:error, %Error{code: :resource_limit}} = Array.to_columns(read, max_bytes: 100_000)
    assert {:error, %Error{code: :resource_limit}} = Array.to_columns(read, max_rows: 10)

    assert {:error, %Error{code: :unsupported_type}} =
             Array.to_columns(Array.from_list!([1, 2]))
  end

  test "G2 the production path never materializes rows" do
    table = Array.from_columns!([{"id", [1, 2, 3]}], schema: [{"id", :u64}])
    :erlang.trace_pattern({Vortex.Array, :to_rows, :_}, true, [:local])
    :erlang.trace_pattern({Vortex.Array, :to_list, :_}, true, [:local])
    :erlang.trace(self(), true, [:call])

    try do
      assert {:ok, %{"id" => [1, 2, 3]}} = Array.to_columns(table)
    after
      :erlang.trace(self(), false, [:call])
      :erlang.trace_pattern({Vortex.Array, :_, :_}, false, [:local])
    end

    refute_received {:trace, _, :call, {Vortex.Array, :to_rows, _}}
    refute_received {:trace, _, :call, {Vortex.Array, :to_list, _}}
  end

  test "strings survive conversion whatever their size, repetition or position" do
    sizes = [0, 1, 12, 13, 64, 65, 500, 1023, 1024, 1025, 5000]

    # 3,000 distinct strings push repeated ones out of the table that recognizes them.
    values =
      for row <- 0..5_999 do
        size = Enum.at(sizes, rem(row, 11))

        cond do
          rem(row, 7) == 0 -> nil
          rem(row, 2) == 0 -> String.duplicate("é", div(size, 2))
          true -> String.pad_leading("#{rem(row, 3_000)}", size, "x")
        end
      end

    for type <- [:utf8, :binary] do
      array = Array.from_list!(values, dtype: {:nullable, type})
      limits = [max_rows: 10_000, max_bytes: 100_000_000]
      assert Array.to_list!(array, limits) == values

      assert array |> Array.slice!(17, 4_000) |> Array.to_list!(limits) ==
               Enum.slice(values, 17, 4_000)

      picks = for row <- 0..5_999, do: rem(row * 7_919, 50)
      taken = Array.take!(array, picks, limits)
      assert Array.to_list!(taken, limits) == Enum.map(picks, &Enum.at(values, &1))
    end

    assert Array.to_list!(Array.from_list!([nil, nil], dtype: {:nullable, :utf8})) == [nil, nil]
  end

  test "a string that is kept does not keep its column in memory" do
    for size <- [10, 64, 65, 200, 1_500] do
      values = for row <- 1..2_000, do: String.pad_leading("#{row}", size, "x")
      column = Array.to_list!(Array.from_list!(values, dtype: :utf8), max_bytes: 100_000_000)

      for string <- Enum.take_every(column, 97) do
        assert :binary.referenced_byte_size(string) <= max(size, 1024)
      end
    end
  end

  test "repeated strings count against :max_bytes each time" do
    payload = String.duplicate("a", 1_000)
    array = Array.take!(Array.from_list!([payload], dtype: :utf8), List.duplicate(0, 100))

    assert {:error, %Vortex.Error{code: :resource_limit}} =
             Array.to_list(array, max_bytes: 100_000)

    assert Array.to_list!(array, max_bytes: 110_000) == List.duplicate(payload, 100)
  end
end
