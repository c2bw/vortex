defmodule Vortex.DataTest do
  use ExUnit.Case, async: true

  require Vortex
  alias Vortex.{Array, Error}

  @moduletag :tmp_dir

  defp dtype(values), do: values |> Array.from_list!() |> Array.dtype()
  defp round_trip(values), do: values |> Array.from_list!() |> Array.to_list!()

  test "types are inferred from nested and mixed values" do
    assert dtype([["a", "b"], []]) == {:list, :utf8}
    assert dtype([[], [1, nil], nil]) == {:nullable, {:list, {:nullable, :i64}}}
    assert dtype([1, 2.5]) == :f64
    assert dtype([nil, 1.5, 2]) == {:nullable, :f64}
    assert dtype([:nan, 1]) == :f64
    assert dtype([:ok, :error, nil]) == {:nullable, :utf8}
    assert dtype([:ok, "text"]) == :utf8

    assert dtype([%{b: 1, a: [~D[2026-01-01]]}]) ==
             {:struct, [{"a", {:list, {:date, :days}}}, {"b", :i64}]}

    assert dtype([%{a: nil}, %{a: 2}]) == {:struct, [{"a", {:nullable, :i64}}]}
    assert dtype([Decimal.new("1.25"), Decimal.new("300")]) == {:decimal, 38, 2}

    assert round_trip([["a"], []]) == [["a"], []]
    assert round_trip([1, 2.5]) == [1.0, 2.5]
    assert round_trip([:ok, nil]) == ["ok", nil]

    assert round_trip([%{x: %{y: 1}}, %{x: %{y: 2}}]) == [
             %{"x" => %{"y" => 1}},
             %{"x" => %{"y" => 2}}
           ]

    assert [a, b] = round_trip([Decimal.new("1.25"), Decimal.new("-300")])
    assert Decimal.equal?(a, "1.25") and Decimal.equal?(b, "-300")
  end

  test "values that cannot be combined explain where" do
    for {values, message} <- [
          {[1, "a"], "it starts with integers but row 1 holds strings"},
          {[true, :other], "it starts with booleans but row 1 holds atoms"},
          {[[], []], "its lists have no values"},
          {[[1, "a"]], "row 0 holds lists whose types do not go together"},
          {[%{a: 1}, %{b: 1}], "the maps in row 1 differ from those before"},
          {[%URI{}], "the type of URI structs is not inferred"},
          {[nil, nil], "no values to infer a type from"}
        ] do
      assert {:error, %Error{code: :schema_mismatch, message: text}} = Array.from_list(values)
      assert text =~ message
    end

    assert {:error, %Error{code: :overflow, details: %{row: 1}}} =
             Array.from_list([0.5, 9_007_199_254_740_993])

    assert {:error, %Error{details: %{row: 0}}} = Array.from_list([true], dtype: :utf8)
  end

  test "rows may leave out keys when asked", %{tmp_dir: dir} do
    rows = [%{a: 1}, %{a: 2, b: 3}]
    assert {:error, %Error{message: message}} = Array.from_rows(rows)
    assert message =~ "missing: nil"

    path = Path.join(dir, "rows.vortex")
    assert :ok = Vortex.write(path, rows, missing: nil)
    assert Vortex.read!(path) |> Array.to_columns!() == %{"a" => [1, 2], "b" => [nil, 3]}

    schema = [a: :i64, b: {:nullable, :i64}, c: {:nullable, :utf8}]

    assert :ok =
             Vortex.write(path, Stream.map(rows, &[&1]),
               missing: nil,
               schema: schema,
               overwrite: true
             )

    assert Vortex.read!(path) |> Array.to_rows!() ==
             [%{"a" => 1, "b" => nil, "c" => nil}, %{"a" => 2, "b" => 3, "c" => nil}]

    assert_raise ArgumentError, ~r/:missing/, fn -> Array.from_rows(rows, missing: 0) end
  end

  test "UUIDs are read and written as text", %{tmp_dir: dir} do
    ids = for i <- 1..500, do: uuid(i)

    raw =
      for <<_::288>> = id <- ids,
          do: id |> String.replace("-", "") |> Base.decode16!(case: :lower)

    path = Path.join(dir, "ids.vortex")
    column = [nil | ids]
    :ok = Vortex.write(path, [id: column, n: 0..500], schema: [id: {:nullable, :uuid}, n: :i64])

    table = Vortex.read!(path)
    assert {:struct, [{"id", {:nullable, :uuid}}, _]} = Array.dtype(table)
    assert Array.to_columns!(table)["id"] == column
    assert Array.to_columns!(table, structs: false)["id"] == [nil | raw]
    assert Array.at!(table, 3) == %{"id" => Enum.at(column, 3), "n" => 3}
    assert Array.to_list!(Array.from_list!(raw, dtype: :uuid)) == ids
    assert Array.to_list!(Array.from_list!([[hd(ids)]], dtype: {:list, :uuid})) == [[hd(ids)]]

    wanted = Enum.at(ids, 41)
    found = Vortex.read!(path, where: Vortex.expr(id == ^wanted))
    assert Array.to_rows!(found) == [%{"id" => wanted, "n" => 42}]
    assert Vortex.read!(path, where: Vortex.expr(id in ^[wanted, hd(ids)])) |> Array.length() == 2

    for bad <- ["", "x", String.duplicate("g", 36), String.replace(wanted, "-", "_"), 1] do
      assert {:error, %Error{code: :schema_mismatch}} = Array.from_list([bad], dtype: :uuid)
    end

    # Raw bytes without a schema say what to do.
    assert {:error, %Error{message: message}} = Array.from_columns(id: [<<255, 254, 0::112>>])
    assert message =~ ":uuid"
  end

  test "columns are read with [] and Enum explains itself" do
    table = Array.from_columns!(id: 1..3, at: [%{x: 1}, %{x: 2}, %{x: 3}])
    assert Array.to_list!(table["id"]) == [1, 2, 3]
    assert Array.to_list!(table[:at][:x]) == [1, 2, 3]
    assert table["nope"] == nil
    assert table[:id]["x"] == nil
    assert_raise ArgumentError, ~r/at\/2/, fn -> table[0] end
    assert_raise ArgumentError, ~r/to_rows/, fn -> Enum.count(table) end
    assert_raise ArgumentError, ~r/immutable/, fn -> put_in(table[:id], 1) end
  end

  test "errors name the file", %{tmp_dir: dir} do
    missing = Path.join(dir, "nope.vortex")

    assert {:error, %Error{code: :not_found, source: ^missing, message: text}} =
             Vortex.read(missing)

    assert text =~ missing
    assert {:error, %Error{source: ^dir, message: text}} = Vortex.open(dir)
    assert text =~ "the path is a folder"
    assert {:error, %Error{message: text}} = Vortex.open("~/nope.vortex")
    assert text =~ "Path.expand/1"

    text = Path.join(dir, "text")
    File.write!(text, String.duplicate("text", 100))
    assert {:error, %Error{code: :invalid_format, source: ^text}} = Vortex.open(text)
    assert {:error, %Error{code: :already_exists, source: ^text}} = Vortex.write(text, a: [1])
    assert {:error, %Error{source: ^missing}} = Vortex.Arrow.read_ipc_file(missing)
    assert {:error, %Error{source: nil}} = Vortex.open({:binary, "text"})
  end

  defp uuid(i) do
    hex = Base.encode16(:crypto.hash(:md5, <<i::32>>), case: :lower)
    <<a::binary-8, b::binary-4, c::binary-4, d::binary-4, e::binary-12>> = hex
    Enum.join([a, b, c, d, e], "-")
  end
end
