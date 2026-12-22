defmodule Vortex.InteropFilesTest do
  use ExUnit.Case, async: true
  alias Vortex.{Array, Arrow}

  # Written by other programs with `scripts/interop_matrix.py fixtures`. `producers.json` has
  # their versions. `test/interop/matrix_test.exs` covers more, and needs Python.
  @folder Path.expand("../fixtures/interop", __DIR__)

  test "the files are those of the recorded producers" do
    producers = @folder |> Path.join("producers.json") |> File.read!() |> Jason.decode!()
    assert Enum.sort(["producers.json" | Map.keys(producers)]) == Enum.sort(File.ls!(@folder))

    for {name, %{"sha256" => sha256}} <- producers do
      bytes = @folder |> Path.join(name) |> File.read!()
      assert Base.encode16(:crypto.hash(:sha256, bytes), case: :lower) == sha256
    end
  end

  test "a file of vortex-data and a stream of PyArrow hold the same rows" do
    file = Vortex.open!(Path.join(@folder, "python.vortex"))
    rows = file |> Vortex.read!() |> Array.to_columns!()

    stream =
      @folder |> Path.join("pyarrow.arrows") |> File.stream!(65_536) |> Arrow.from_ipc_stream!()

    assert Array.to_columns!(stream) == rows

    ids = Enum.to_list(0..2_999)
    assert rows["sequence"] == ids
    assert rows["constant"] == List.duplicate(42, 3_000)
    assert rows["runs"] == Enum.map(ids, &div(&1, 1_000))
    assert rows["sparse"] == Enum.map(ids, &if(rem(&1, 997) == 0, do: &1, else: 0))
    assert rows["mostly_null"] == Enum.map(ids, &if(rem(&1, 991) == 0, do: &1))

    assert Enum.at(rows["time"], 2_999) ==
             DateTime.from_unix!(1_700_000_000_000_000 + 2_999 * 1_000_003, :microsecond)

    assert Vortex.sum!(file, :small) == Enum.sum(rows["small"])
    assert Vortex.max!(file, :wide) == Enum.max(rows["wide"])
    assert Decimal.equal?(Vortex.sum!(file, :amount), Enum.reduce(rows["amount"], &Decimal.add/2))
  end

  test "a file of DuckDB" do
    rows = @folder |> Path.join("duckdb.vortex") |> Vortex.read!() |> Array.to_rows!()
    assert length(rows) == 3_000

    for {row, i} <- Enum.with_index(rows) do
      assert row == %{
               "id" => i,
               "text" => if(rem(i, 5) != 0, do: "text #{rem(i, 90)}"),
               "ratio" => i / 8,
               "day" => Date.add(~D[2020-01-01], rem(i, 4_000)),
               "amount" => Decimal.new(1, (i * 100 + 7) * 100, -2),
               "flag" => rem(i, 3) == 0,
               "items" => [i, nil],
               "nested" => %{"a" => i, "b" => "x#{i}"}
             }
    end
  end
end
