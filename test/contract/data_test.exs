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

  test "UUIDs become text at every depth and in every encoding", %{tmp_dir: dir} do
    ids = for i <- 1..3, do: uuid(i)
    [a, b, c] = ids
    raw = for id <- ids, do: id |> String.replace("-", "") |> Base.decode16!(case: :lower)
    pair = {:struct, [id: {:nullable, :uuid}]}

    schema = [
      list: {:list, {:nullable, :uuid}},
      fixed: {:fixed_size_list, :uuid, 2},
      row: {:nullable, pair},
      rows: {:list, pair},
      # A decimal beside it takes the path that reads value by value.
      mixed: {:struct, [id: :uuid, n: {:decimal, 10, 2}]}
    ]

    rows =
      for {id, other} <- [{a, b}, {b, c}, {c, a}] do
        %{
          list: [id, nil],
          fixed: [id, other],
          row: if(id != b, do: %{id: id}),
          rows: [%{id: other}, %{id: nil}],
          mixed: %{id: id, n: Decimal.new("1.25")}
        }
      end

    table = Array.from_rows!(rows, schema: schema)
    assert Array.to_rows!(table, keys: :atoms) == rows
    assert Array.at!(table, 1)["fixed"] == [b, c]
    assert Array.at!(table[:fixed], 1, structs: false) == Enum.drop(raw, 1)
    assert Array.to_list!(table[:fixed], structs: false) |> hd() == Enum.take(raw, 2)
    assert %{"mixed" => [%{"id" => first} | _]} = Array.to_columns!(table, structs: false)
    assert first == hd(raw)

    # Repeated values and nulls are stored in other encodings.
    path = Path.join(dir, "repeated.vortex")
    column = List.duplicate(a, 2_000) ++ List.duplicate(nil, 2_000) ++ [b]
    :ok = Vortex.write(path, [id: column], schema: [id: {:nullable, :uuid}])
    assert path |> Vortex.read!() |> Array.to_columns!() == %{"id" => column}
    empty = Array.from_list!([], dtype: :uuid)
    assert Array.to_list!(empty) == []
    assert_raise ArgumentError, ~r/:structs/, fn -> Array.to_list(table, structs: 1) end
  end

  # Took a minute in a debug build, as each stored row decoded all of them again.
  @tag timeout: 20_000
  test "long runs of UUIDs and nulls are read quickly", %{tmp_dir: dir} do
    path = Path.join(dir, "runs.vortex")
    column = List.duplicate(uuid(1), 20_000) ++ List.duplicate(nil, 20_000) ++ [uuid(2)]
    :ok = Vortex.write(path, [id: column], schema: [id: {:nullable, :uuid}])
    table = Vortex.read!(path)
    assert Array.to_columns!(table) == %{"id" => column}
    assert Array.to_list!(Array.slice!(table[:id], 19_999, 2)) == [uuid(1), nil]
    assert Array.at!(table[:id], 40_000) == uuid(2)

    assert table |> Array.group_by!(:id, n: :count) |> Array.to_rows!() |> Enum.sort() ==
             Enum.sort(
               for {id, n} <- [{uuid(1), 20_000}, {nil, 20_000}, {uuid(2), 1}],
                   do: %{"id" => id, "n" => n}
             )
  end

  test "timestamps are those of DateTime.from_unix/2" do
    days = [-719_529, -719_528, -719_469, -719_468, -719_163, -1, 0, 59, 11_016, 47_541]
    edges = [-377_705_116_800, -377_705_116_799, 253_402_300_799]
    :rand.seed(:exsss, {1, 2, 3})
    random = for _ <- 1..5_000, do: Enum.random(-377_705_116_800..253_402_300_799)
    some = edges ++ random ++ Enum.map(days, &(&1 * 86_400))
    # Every day of 800 years, on both sides of 1970 and of leap years. The unit only changes how
    # the time of day is split, so one of them is enough.
    every_day = Enum.map(-146_097..146_097, &(&1 * 86_400))

    for {unit, name, factor, seconds} <- [
          {:seconds, :second, 1, some},
          {:ms, :millisecond, 1_000, some},
          {:us, :microsecond, 1_000_000, some ++ every_day}
        ] do
      counts = Enum.flat_map(seconds, &[&1 * factor, &1 * factor + factor - 1])
      times = Enum.map(counts, &DateTime.from_unix!(&1, name))
      budget = [max_bytes: 1_000_000_000]

      utc = Array.from_list!(counts, dtype: {:timestamp, unit, "UTC"})
      assert Array.to_list!(utc, budget) == times
      naive = Array.from_list!(counts, dtype: {:timestamp, unit, nil})
      assert Array.to_list!(naive, budget) == Enum.map(times, &DateTime.to_naive/1)

      for count <- [-377_705_116_800 * factor - 1, 253_402_300_800 * factor] do
        array = Array.from_list!([count], dtype: {:timestamp, unit, "UTC"})
        assert {:error, %Error{code: :overflow}} = Array.to_list(array)
        assert Array.to_list!(array, structs: false) == [count]
      end
    end
  end

  test "atom keys of any alphabet at every depth" do
    long = String.to_atom(String.duplicate("名", 255))
    value = %{:日 => 1, :"👩‍👩‍👧" => "x", :é => %{:ключ => [%{日: nil}, %{日: 2}]}, long => true}

    text = %{
      "日" => 1,
      "👩‍👩‍👧" => "x",
      "é" => %{"ключ" => [%{"日" => nil}, %{"日" => 2}]},
      "#{long}" => true
    }

    row = %{a: value, 本: [value]}
    result = %{"a" => text, "本" => [text]}
    table = Array.from_rows!([row, row])
    assert Array.to_rows!(table) == [result, result]
    assert Array.to_rows!(table, keys: :atoms!) == [row, row]
    {:struct, schema} = Array.dtype(table)

    for array <- [
          Array.from_rows!([row, row], schema: schema),
          Array.from_rows!([row, row], schema: schema, missing: nil),
          Array.from_rows!([row, row], missing: nil),
          Array.from_rows!([row, result], schema: schema),
          Array.from_columns!(a: [value, value], 本: [[value], [value]]),
          Array.from_columns!(%{"a" => [text, value], "本" => [[value], [text]]}, schema: schema)
        ] do
      assert Array.to_rows!(array) == [result, result]
    end

    assert Array.to_list!(Array.from_list!([value])) == [text]

    # A name without an atom is not in the data, and does not become an atom.
    name = "没有 #{System.unique_integer([:positive])}"
    schema = [a: {:struct, [{name, :i64}]}]

    assert {:error, %Error{code: :schema_mismatch}} =
             Array.from_rows([%{a: %{日: 1}}], schema: schema)

    assert_raise ArgumentError, fn -> String.to_existing_atom(name) end

    assert [%{"a" => %{^name => 1}}] =
             Array.to_rows!(Array.from_rows!([%{a: %{name => 1}}], schema: schema))
  end

  test "rows without a schema give the same table and errors as columns" do
    same = fn rows ->
      columns = Map.new(Map.keys(hd(rows)), fn key -> {key, Enum.map(rows, & &1[key])} end)
      table = Array.from_rows!(rows)
      expected = Array.from_columns!(columns)
      assert Array.dtype(table) == Array.dtype(expected)
      assert Array.to_rows!(table) == Array.to_rows!(expected)
      table
    end

    values = [
      {1, 2.5},
      {nil, 1},
      {:active, "text"},
      {true, nil},
      {~D[2026-01-01], nil},
      {~U[2026-01-01 00:00:00Z], ~U[2026-01-01 00:00:00.5Z]},
      {Decimal.new("1.5"), Decimal.new("20.25")},
      {[1, nil], [2.5]},
      {%{x: 1, y: [%{z: "a"}]}, %{x: nil, y: []}},
      {:nan, 1}
    ]

    for {a, b} <- values, do: same.([%{v: a, n: 1}, %{v: b, n: 2}])

    # Fields are sorted by name, also with keys of both kinds, many keys and other alphabets.
    row = Map.new(1..40, &{:"key_#{&1}", &1})
    same.([row, row])
    same.([%{"b" => 1, "a" => 2}, %{"b" => 3, "a" => 4}])
    same.([%{"a" => 1, z: 2}, %{"a" => 3, z: 4}])
    same.([%{"ключ" => 2, é: 1, 日本: "x"}])

    # More cells than one native call takes.
    wide = for i <- 1..60_000, do: Map.new(1..40, fn c -> {:"c#{c}", i * c} end)
    table = Array.from_rows!(wide)
    assert Array.length(table) == 60_000
    assert Array.sum!(table[:c40]) == 40 * div(60_000 * 60_001, 2)

    for {rows, code, text} <- [
          {[%{a: 1}, %{a: "x"}], :schema_mismatch, ~r/"a": it starts with integers but row 1/},
          {[%{a: 1}, %{a: 1, b: 2}], :schema_mismatch, ~r/row 1 does not have the same keys/},
          {[%{a: 1}, :x], :schema_mismatch, ~r/row 1 does not have the same keys/},
          {[%{a: nil}], :schema_mismatch, ~r/no values to infer/},
          {[%{:a => 1, "a" => 2}], :schema_mismatch, ~r/appears twice/},
          {[%{a: 1}, %{a: 2 ** 70}], :overflow, ~r/"a", row 1/},
          {[%{a: "x"}, %{a: <<255>>}], :schema_mismatch, ~r/not valid text/},
          {[%{}], :schema_mismatch, ~r/not a plain map/},
          {[~D[2026-01-01]], :schema_mismatch, ~r/not a plain map/}
        ] do
      assert {:error, %Error{code: ^code, message: message}} = Array.from_rows(rows)
      assert message =~ text
    end
  end

  # The rules for types, written plainly: a type is {nullable?, kind}, and types merge in pairs.
  defmodule Reference do
    def infer(values), do: values |> Enum.map(&type/1) |> merge_all() |> dtype()

    defp merge_all(types), do: Enum.reduce(types, {false, :none}, &merge(&2, &1))

    defp type(nil), do: {true, :none}
    defp type(value) when is_boolean(value), do: {false, :bool}
    defp type(value) when is_integer(value), do: {false, :i64}
    defp type(value) when is_float(value), do: {false, :f64}
    defp type(value) when is_binary(value), do: {false, :utf8}
    defp type(value) when value in [:nan, :infinity, :neg_infinity], do: {false, :special}
    defp type(value) when is_atom(value), do: {false, :atom}
    defp type(%Date{}), do: {false, {:date, :days}}
    defp type(%Time{}), do: {false, {:time, :us}}
    defp type(%NaiveDateTime{}), do: {false, {:timestamp, :us, nil}}
    defp type(%DateTime{time_zone: "Etc/UTC"}), do: {false, {:timestamp, :us, "UTC"}}
    defp type(%DateTime{time_zone: zone}), do: {false, {:timestamp, :us, zone}}

    defp type(%Decimal{coef: coef, exp: exp}) when is_integer(coef),
      do: {false, {:digits, max(length(Integer.digits(coef)) + exp, 0), max(-exp, 0)}}

    defp type(%_{}), do: :error

    defp type(list) when is_list(list) do
      with {_, _} = type <- list |> Enum.map(&type/1) |> merge_all(), do: {false, {:list, type}}
    end

    defp type(map) when is_map(map) do
      fields = Map.new(map, fn {name, value} -> {to_string(name), type(value)} end)
      valid = map_size(fields) in 1..map_size(map)//1 and map_size(fields) == map_size(map)
      if valid and :error not in Map.values(fields), do: {false, {:struct, fields}}, else: :error
    end

    defp type(_value), do: :error

    defp merge({null_a, a}, {null_b, b}) do
      with kind when kind != :error <- kinds(a, b), do: {null_a or null_b, kind}
    end

    defp merge(_, _), do: :error

    defp kinds(same, same), do: same
    defp kinds(:none, kind), do: kind
    defp kinds(kind, :none), do: kind
    defp kinds({:digits, a, b}, {:digits, c, d}), do: {:digits, max(a, c), max(b, d)}

    defp kinds({:list, a}, {:list, b}) do
      with {_, _} = type <- merge(a, b), do: {:list, type}
    end

    defp kinds({:struct, a}, {:struct, b}) do
      fields = Map.merge(a, b, fn _name, a, b -> merge(a, b) end)
      same = Map.keys(a) == Map.keys(b) and :error not in Map.values(fields)
      if same, do: {:struct, fields}, else: :error
    end

    defp kinds(a, b) do
      cond do
        a in [:i64, :f64, :special] and b in [:i64, :f64, :special] -> :f64
        a in [:utf8, :atom, :special] and b in [:utf8, :atom, :special] -> :utf8
        true -> :error
      end
    end

    defp dtype({nullable, kind}) do
      with {:ok, dtype} <- of_kind(kind),
           do: {:ok, if(nullable, do: {:nullable, dtype}, else: dtype)}
    end

    defp dtype(:error), do: :error

    defp of_kind(:none), do: :error
    defp of_kind(:special), do: {:ok, :f64}
    defp of_kind(:atom), do: {:ok, :utf8}
    defp of_kind({:digits, a, b}) when a + b > 76, do: :error
    defp of_kind({:digits, a, b}), do: {:ok, {:decimal, max(a + b, 38), b}}

    defp of_kind({:list, type}) do
      with {:ok, dtype} <- dtype(type), do: {:ok, {:list, dtype}}
    end

    defp of_kind({:struct, fields}) do
      fields = for {name, type} <- Enum.sort(fields), do: {name, dtype(type)}

      if List.keymember?(fields, :error, 1),
        do: :error,
        else: {:ok, {:struct, for({name, {:ok, dtype}} <- fields, do: {name, dtype})}}
    end

    defp of_kind(kind), do: {:ok, kind}
  end

  test "types are inferred by the same rules at every depth" do
    paris = %{~U[2026-01-01 00:00:00Z] | time_zone: "Europe/Paris", utc_offset: 3600}

    plain =
      [1, 2 ** 70, -1.5, true, nil, "text", <<255>>, <<1::3>>, :atom, :nan, :infinity] ++
        [~D[2026-01-01], ~T[10:00:00], ~N[2026-01-01 00:00:00], ~U[2026-01-01 00:00:00Z]] ++
        [
          %{~U[2026-01-01 00:00:00Z] | time_zone: "UTC"},
          paris,
          {1},
          1..2,
          self(),
          [],
          %{},
          %{"__struct__" => "x"}
        ] ++
        Enum.map(
          ~w(0 1.5 -0.001 1e5 1e-5 1e70 1e80 1e-80),
          &Decimal.new/1
        ) ++
        [Decimal.new("NaN"), Decimal.new(1, 2 ** 64, -3), Decimal.new(1, 10 ** 38, -40)] ++
        [
          Decimal.new(1, 10 ** 76 - 1, 0),
          Decimal.new(1, 10 ** 76, 0),
          Decimal.new(-1, 10 ** 75, -1),
          Decimal.new(1, 2 ** 300, 0),
          Decimal.new(1, 10 ** 19 - 1, 0),
          Decimal.new(1, 10 ** 19, 0)
        ]

    fields = [
      %{x: 1},
      %{"x" => nil},
      %{x: 1, y: "a"},
      %{"y" => :b, "x" => 2.5},
      %{:x => 1, "x" => 2},
      %{:日本 => 1, "é" => [nil]},
      %{"日本" => 1.5, :é => [%{a: 1}]},
      Map.new(1..40, &{"key #{&1}", &1}),
      Map.new(1..40, &{:"key #{&1}", &1 * 0.5})
    ]

    nested =
      plain ++ fields ++ Enum.map(plain ++ fields, &[&1]) ++ [[1, nil], [[1], [2.5]], [[], nil]]

    check = fn values ->
      assert Vortex.DType.infer(values) == Reference.infer(values), inspect(values)
    end

    check.([])
    for a <- nested, do: check.([a])
    for a <- nested, b <- nested, do: check.([a, b])

    :rand.seed(:exsss, {4, 5, 6})

    for _ <- 1..3_000 do
      values = Enum.take_random(nested, :rand.uniform(4))
      check.(values)
      check.([values, Enum.take_random(nested, 1)])
      check.(Enum.map(values, &%{a: &1, b: [&1]}))
    end

    # Names that no field may have, and types deeper than any may be.
    for name <- [nil, true],
        do:
          assert_raise(ArgumentError, ~r/column name/, fn -> Array.from_list([%{name => 1}]) end)

    assert {:error, %Error{}} = Array.from_list([%{1 => 1}])

    for depth <- [40, 100, 5_000] do
      deep = Enum.reduce(1..depth, 1, fn _, value -> [value] end)
      assert {:error, %Error{}} = Array.from_list([deep])
      assert {:error, %Error{}} = Array.from_rows([%{a: deep}])
    end
  end

  test "rows with the same name as another kind of key are an error anywhere" do
    rows = List.duplicate(%{i: 1, d: ~D[2026-01-01]}, 150)
    texts = Enum.map(rows, &Map.new(&1, fn {key, value} -> {"#{key}", value} end))

    for {rows, from, to} <- [{rows, :i, "i"}, {rows, :d, "d"}, {texts, "i", :i}],
        at <- [0, 99, 100, 149] do
      rows =
        List.update_at(rows, at, fn row ->
          {value, row} = Map.pop!(row, from)
          Map.put(row, to, value)
        end)

      assert {:error, %Error{code: :schema_mismatch, message: message}} = Array.from_rows(rows)
      assert message =~ "row #{Kernel.max(at, 1)} does not have the same keys as row 0"

      assert {:error, %Error{code: :schema_mismatch, message: message}} =
               Array.from_rows(rows, missing: nil)

      assert message =~ "a column name appears twice"
    end
  end

  test "both names of UTC are one time zone" do
    etc = ~U[2026-01-01 00:00:00.000000Z]
    utc = %{etc | time_zone: "UTC"}
    type = {:timestamp, :us, "UTC"}

    for {a, b} <- [{etc, utc}, {utc, etc}], count <- [1, 150] do
      values = List.duplicate(a, count) ++ [b]
      list = Array.from_list!(values)
      assert Array.dtype(list) == type
      assert Array.to_list!(list) == List.duplicate(etc, count + 1)

      rows = Enum.map(values, &%{at: &1, all: [&1, a]})
      columns = [all: Enum.map(rows, & &1.all), at: values]

      for table <- [
            Array.from_rows!(rows),
            Array.from_rows!(rows, missing: nil),
            Array.from_columns!(columns)
          ] do
        assert Array.dtype(table) == {:struct, [{"all", {:list, type}}, {"at", type}]}
        assert Array.to_list!(table["at"]) == List.duplicate(etc, count + 1)
      end
    end
  end

  test "rows whose first ones do not tell all types" do
    row = %{i: 1, f: 1.5, t: "a", b: true, d: ~D[2026-01-01], l: [1], m: %{x: 1, y: ["a"]}}
    rows = List.duplicate(row, 150)

    changes = [
      %{},
      %{i: nil},
      %{i: 2.5},
      %{i: "x"},
      %{i: :nan},
      %{i: 2 ** 70},
      %{f: nil, t: nil, b: nil, d: nil, l: nil},
      %{f: 7},
      %{f: 2 ** 60},
      %{f: :infinity},
      %{f: "x"},
      %{t: :atom},
      %{t: :nan},
      %{t: true},
      %{t: 1},
      %{t: :ключ},
      %{t: <<255>>},
      %{t: <<1::3>>},
      %{b: 1},
      %{d: 1},
      %{d: ~N[2026-01-01 00:00:00]},
      %{l: [2.5, nil]},
      %{l: []},
      %{l: ["x"]},
      %{l: [nil]},
      %{l: "x"},
      %{l: [[1]]},
      %{l: nil, m: nil},
      %{m: %{x: nil, y: []}},
      %{m: %{x: 1.5, y: [:b, nil]}},
      %{m: %{"x" => 2, y: nil}},
      %{m: %{:x => 1, "x" => 2}},
      %{m: %{x: 1}},
      %{m: %{x: 1, z: 1}},
      %{m: %{}},
      %{m: ~D[2026-01-01]},
      %{new: 1},
      %{"i" => 1}
    ]

    for change <- changes, at <- [0, 99, 100, 149], missing <- [:error, nil] do
      changed = List.update_at(rows, at, &Map.merge(&1, change))
      dropped = List.update_at(rows, at, &Map.drop(&1, Map.keys(change)))

      for rows <- [changed, dropped] do
        keys = rows |> Enum.flat_map(&Map.keys/1) |> Enum.uniq()
        same = missing == nil or Enum.all?(rows, &(map_size(&1) == length(keys)))
        result = Array.from_rows(rows, missing: missing)

        if same do
          columns = Enum.map(keys, fn key -> {key, Enum.map(rows, &Map.get(&1, key))} end)
          columns = Enum.sort_by(columns, &"#{elem(&1, 0)}")
          types = Enum.map(columns, fn {name, values} -> {"#{name}", Reference.infer(values)} end)

          case Array.from_columns(columns) do
            {:ok, expected} ->
              assert {:ok, table} = result
              types = for {name, {:ok, type}} <- types, do: {name, type}
              assert Array.dtype(expected) == {:struct, types}
              assert Array.dtype(table) == {:struct, types}
              assert Array.to_rows!(table) == Array.to_rows!(expected)
              given = Array.from_columns!(columns, schema: types)
              assert Array.to_rows!(table) == Array.to_rows!(given)

              for {name, values} <- columns, name in [:l, :m] do
                list = Array.from_list!(values)
                assert Array.dtype(list) == List.keyfind(types, "#{name}", 0) |> elem(1)
                assert Array.to_list!(list) == Array.to_list!(given["#{name}"])
              end

            {:error, %{code: code, details: details}} ->
              assert {:error, %{code: ^code, details: ^details}} = result
          end
        else
          assert {:error, %Error{code: :schema_mismatch, message: message}} = result
          assert message =~ "does not have the same keys"
        end
      end
    end

    # Nothing in the first rows but nulls and empty lists.
    late = List.duplicate(%{n: nil, l: [], id: 1}, 120)

    for {value, list, n, l} <- [
          {1, [1], :i64, :i64},
          {~D[2026-01-01], [~D[2026-01-01]], {:date, :days}, {:date, :days}}
        ] do
      type = {:struct, [{"id", :i64}, {"l", {:list, l}}, {"n", {:nullable, n}}]}
      table = Array.from_rows!(late ++ [%{n: value, l: list, id: 2}])
      assert Array.dtype(table) == type
      assert Array.at!(table, 120) == %{"id" => 2, "l" => list, "n" => value}
    end

    # Columns of lists that do not have the same length, or not the same as others.
    long = List.duplicate([1], 150)

    for {columns, text} <- [
          {[a: long, b: tl(long)], ~r/"b": it has 149 rows but "a" has 150/},
          {[a: long, b: [1]], ~r/"b": it has 1 rows but "a" has 150/},
          {[a: [1], b: long], ~r/"b": it has 150 rows but "a" has 1/}
        ] do
      assert {:error, %Error{code: :schema_mismatch, message: message}} =
               Array.from_columns(columns)

      assert message =~ text
    end

    # Special numbers alone are floats, and text once there is text.
    nans = List.duplicate(%{v: :nan}, 150)
    assert Array.dtype(Array.from_rows!(nans)) == {:struct, [{"v", :f64}]}
    assert Array.dtype(Array.from_rows!(nans ++ [%{v: "a"}])) == {:struct, [{"v", :utf8}]}
  end

  test "rows with gaps give the same table and errors as filled columns" do
    same = fn rows ->
      keys = rows |> Enum.flat_map(&Map.keys/1) |> Enum.uniq()
      columns = Enum.map(keys, fn key -> {key, Enum.map(rows, &Map.get(&1, key))} end)
      expected = Array.from_columns(Enum.sort_by(columns, &"#{elem(&1, 0)}"))

      case Array.from_rows(rows, missing: nil) do
        {:ok, table} ->
          expected = Error.unwrap!(expected)
          assert Array.dtype(table) == Array.dtype(expected)
          assert Array.to_rows!(table) == Array.to_rows!(expected)
          table

        {:error, error} ->
          assert {:error, %{code: code, details: details}} = expected
          assert {error.code, error.details} == {code, details}
          error
      end
    end

    paris = %{~U[2026-01-01 00:00:00Z] | time_zone: "Europe/Paris", utc_offset: 3600}

    # Every pair of these, so that each type meets each other type, nulls and gaps.
    values = [
      1,
      2 ** 70,
      2.5,
      true,
      nil,
      "text",
      <<255>>,
      <<1::3>>,
      :atom,
      :nan,
      ~D[2026-01-01],
      ~T[10:00:00],
      ~N[2026-01-01 00:00:00],
      ~U[2026-01-01 00:00:00.5Z],
      paris,
      %{paris | time_zone: "Europe/Berlin"},
      Decimal.new("1.5"),
      [1, nil],
      [2.5],
      %{x: 1},
      %{y: "a"},
      {1, 2},
      1..2
    ]

    for a <- values, b <- values do
      same.([%{v: a, n: 1}, %{v: b}, %{}])
      same.([%{n: 1}, %{v: a, m: 1}, %{v: b, l: "x"}])
    end

    # Keys in any order, of both kinds, of other alphabets, and more than a small map holds.
    same.([%{"b" => 1}, %{"a" => 2, "c" => true}, %{"c" => nil, "b" => 3}])
    same.([%{"a" => 1}, %{z: 4}, %{:é => 1, "ключ" => 2, :日本 => "x"}])
    same.(for i <- 1..200, do: Map.new(1..rem(i * 37, 90)//1, &{:"key_#{rem(&1 * i, 97)}", &1}))
    same.(for i <- 1..200, do: %{"only #{i}" => i})

    assert Array.dtype(same.([%{a: 1}, %{a: 2, b: "x"}])) ==
             {:struct, [{"a", :i64}, {"b", {:nullable, :utf8}}]}

    # More cells than one native call takes.
    wide = for i <- 1..60_000, do: Map.new(1..40, fn c -> {:"c#{c + rem(i, 2)}", i * c} end)
    table = Array.from_rows!(wide, missing: nil)
    assert Array.length(table) == 60_000
    assert Array.null_count(table[:c41]) == {:ok, 30_000}

    for {rows, text} <- [
          {[%{a: nil}, %{}], ~r/no values to infer/},
          {[%{}, %{}], ~r/the rows have no keys/},
          {[%{a: 1}, :x], ~r/row 1 is not a plain map/},
          {[%{a: 1}, ~D[2026-01-01]], ~r/row 1 is not a plain map/},
          {[%{:a => 1}, %{"a" => 2}], ~r/appears twice/}
        ] do
      assert {:error, %Error{code: :schema_mismatch, message: message}} =
               Array.from_rows(rows, missing: nil)

      assert message =~ text
    end

    for key <- [1, nil, {:a}] do
      assert_raise ArgumentError, ~r/expected a column name/, fn ->
        Array.from_rows([%{key => 1}], missing: nil)
      end
    end

    assert {:error, :schema_mismatch} = Vortex.Native.array_infer_rows([%{a: 1} | :tail], true)
  end

  # Structs are made natively, and compared here with those of Elixir's own functions.
  test "dates, times and decimals are the same in columns, rows and nested values" do
    :rand.seed(:exsss, {1, 2, 3})
    epoch = ~D[1970-01-01]
    # The precision of the parts of a second for each unit.
    clocks = [seconds: {:second, 1}, ms: {:millisecond, 1_000}, us: {:microsecond, 1_000_000}]
    many = &Enum.map(1..120, fn _ -> :rand.uniform(&1) end)
    near = Enum.flat_map(1..40, &[&1, &1, 61 * &1, 86_400 * &1])

    dates = [0, -1, -3_652_059, 2_932_896] ++ many.(2_000_000) ++ Enum.to_list(1..100)
    decimals = [0, -1, 2 ** 63, -(2 ** 63), 2 ** 64, 10 ** 38 - 1, 1 - 10 ** 38] ++ near

    cases =
      [
        {{:date, :days}, dates, &Date.add(epoch, &1)},
        {{:date, :ms}, Enum.map(dates, &(&1 * 86_400_000)),
         &Date.add(epoch, div(&1, 86_400_000))},
        {{:decimal, 38, 2}, decimals,
         &%Decimal{sign: if(&1 < 0, do: -1, else: 1), coef: abs(&1), exp: -2}},
        # So far apart that no struct is close to another.
        {{:timestamp, :us, "UTC"}, Enum.flat_map(1..12, fn _ -> many.(2 * 10 ** 15) end),
         &DateTime.from_unix!(&1, :microsecond)},
        {{:decimal, 5, -3}, [7, -7], &%Decimal{sign: div(&1, 7), coef: 7, exp: 3}},
        {{:time, :ns}, near, & &1},
        {{:timestamp, :ns, "UTC"}, near, & &1},
        {{:duration, :us}, near, & &1}
      ] ++
        Enum.flat_map(clocks, fn {unit, {name, per_second}} ->
          day = 86_400 * per_second
          years = -377_705_116_800 * per_second
          counts = near ++ many.(per_second) ++ many.(50 * 365 * day)

          counts =
            counts ++ Enum.map(counts, &(-&1)) ++ [0, years, 253_402_300_800 * per_second - 1]

          [
            {{:time, unit}, [0, day - 1] ++ many.(day - 1) ++ Enum.filter(near, &(&1 < day)),
             fn count ->
               time = DateTime.to_time(DateTime.from_unix!(count, name))
               Map.update!(time, :microsecond, & &1)
             end},
            {{:timestamp, unit, nil}, counts, &DateTime.to_naive(DateTime.from_unix!(&1, name))},
            {{:timestamp, unit, "UTC"}, counts, &DateTime.from_unix!(&1, name)},
            {{:timestamp, unit, "Europe/Paris"}, counts, &DateTime.from_unix!(&1, name)}
          ]
        end)

    for {type, stored, make} <- cases do
      stored = Enum.intersperse(stored, nil) ++ stored
      made = Enum.map(stored, &(&1 && make.(&1)))
      type = {:nullable, type}

      nested = fn values ->
        for v <- values,
            do: %{v: v, l: v && [v, nil, v], f: [v, v], s: %{"in" => v}, r: [%{x: v}]}
      end

      schema = [
        v: type,
        l: {:nullable, {:list, type}},
        f: {:fixed_size_list, type, 2},
        s: {:struct, in: type},
        r: {:list, {:struct, x: type}}
      ]

      table = Array.from_rows!(nested.(stored), schema: schema)
      budget = [max_bytes: 100_000_000]
      column = Array.to_list!(table[:v], budget)
      # Every field, and the terms without conversions between numbers.
      assert Enum.all?(Enum.zip(column, made), fn {a, b} -> a === b end), inspect(type)
      assert Array.to_list!(table[:v], [structs: false] ++ budget) == stored

      strings = Enum.map(nested.(made), &Map.new(&1, fn {k, v} -> {"#{k}", text_keys(v)} end))
      assert Array.to_rows!(table, budget) === strings
      columns = Map.new(~w(v l f s r), fn name -> {name, Enum.map(strings, & &1[name])} end)
      assert Array.to_columns!(table, budget) === columns

      if match?({:nullable, {:date, _}}, type) do
        atoms = Array.to_rows!(table, [keys: :atoms] ++ budget)
        assert Enum.map(atoms, & &1.r) === Enum.map(made, &[%{x: &1}])
      end

      # Structs take as much of the budget as stored values.
      few = Array.slice!(table, 0, 9)

      fits = fn opts, bytes ->
        match?({:ok, _}, Array.to_rows(few, [max_bytes: bytes] ++ opts))
      end

      # The step at which reading stored values starts to fit, found by halving.
      least =
        Enum.reduce(14..0//-1, 0, fn power, below ->
          if fits.([structs: false], below + 2 ** power), do: below, else: below + 2 ** power
        end) + 1

      assert fits.([], least) and not fits.([], least - 1)
    end
  end

  defp text_keys(list) when is_list(list), do: Enum.map(list, &text_keys/1)
  defp text_keys(%{x: value}), do: %{"x" => value}
  defp text_keys(value), do: value

  test "a value without an exact struct is an error wherever it is visible" do
    for {type, bad, code} <- [
          {{:date, :days}, 2_932_897, :overflow},
          {{:date, :days}, -3_652_060, :overflow},
          {{:date, :ms}, 86_400_001, :invalid_cast},
          {{:date, :ms}, 2_932_897 * 86_400_000, :overflow},
          {{:timestamp, :seconds, "UTC"}, 253_402_300_800, :overflow},
          {{:timestamp, :us, nil}, -2 ** 63, :overflow},
          {{:timestamp, :ms, nil}, 2 ** 63 - 1, :overflow}
        ] do
      rows = [%{id: 1, v: 0, l: [0], s: %{v: 0}}, %{id: 2, v: bad, l: [0, bad], s: %{v: bad}}]
      schema = [id: :i64, v: type, l: {:list, type}, s: {:struct, v: type}]
      table = Array.from_rows!(rows, schema: schema)

      for {operation, result} <- [
            to_rows: Array.to_rows(table),
            to_columns: Array.to_columns(table),
            to_columns: Array.to_columns(table, columns: ["l"]),
            to_list: Array.to_list(table[:v]),
            to_list: Array.to_list(table[:l]),
            to_list: Array.to_list(table[:s])
          ] do
        assert {:error, %Error{code: ^code, details: details} = error} = result
        assert details.hint =~ "structs: false"
        assert error.operation == if(operation == :to_rows, do: :to_list, else: operation)
      end

      assert Array.to_rows!(table, structs: false, keys: :atoms) == rows
      assert {:ok, %{"id" => [1, 2]}} = Array.to_columns(table, columns: [:id])

      # Behind a null, the value is not read.
      hidden = Array.from_list!([true, false])

      masked =
        Array.evaluate!(
          Array.from_columns!(k: hidden, s: table[:s]),
          Vortex.expr(if_else(k, s, nil))
        )

      zero = %{"v" => hd(Array.to_list!(table[:v] |> Array.slice!(0, 1)))}
      assert Array.to_list!(masked) == [zero, nil]
    end
  end

  test "dates are the same however often they repeat" do
    first = -3_652_059
    last = 2_932_896
    # Every day of 12 years around a century without and one with a leap day, and both ends.
    days =
      Enum.concat([
        Enum.to_list(first..(first + 800)),
        Enum.to_list(-27_000..-24_000),
        Enum.to_list(9_000..12_000),
        Enum.to_list((last - 800)..last)
      ])

    expected = Enum.map(days, &Date.add(~D[1970-01-01], &1))
    assert hd(expected) == ~D[-8029-01-02] and List.last(expected) == ~D[9999-12-31]

    # More distinct dates than are kept, repeated, with nulls between them.
    days = days ++ [nil] ++ Enum.reverse(days) ++ [nil | days]
    expected = expected ++ [nil] ++ Enum.reverse(expected) ++ [nil | expected]
    type = {:nullable, {:date, :days}}
    array = Array.from_list!(expected, dtype: type)
    assert Array.to_list!(array, structs: false) == days
    assert Array.to_list!(array) == expected
    table = Array.from_columns!(d: array, l: Array.from_list!(Enum.map(expected, &[&1, &1])))
    assert Array.to_columns!(table)["d"] == expected
    assert Array.to_columns!(table)["l"] == Enum.map(expected, &[&1, &1])
    assert Array.to_rows!(table) == Enum.map(expected, &%{"d" => &1, "l" => [&1, &1]})
  end

  test "values below structs and lists are read as those of a column" do
    uuid = "550e8400-e29b-41d4-a716-446655440000"

    good = [
      {:i8, [-128, 127]},
      {:u64, [0, 2 ** 64 - 1]},
      {:f32, [1.5, 2, :nan, :infinity, :neg_infinity]},
      {:f64, [1.5, -0.0]},
      {:bool, [true, false]},
      {:utf8, ["", "é", :atom, "text that is too long to be kept inline"]},
      {:binary, ["", <<255, 0>>]},
      {:uuid, [uuid, <<7::128>>]},
      {{:decimal, 5, 2}, [Decimal.new("1.25"), -300]},
      {{:decimal, 40, 0}, [Decimal.new("1e30"), 7]},
      {{:date, :days}, [~D[2026-01-01], 5]},
      {{:time, :us}, [~T[10:00:00.5], 86_399_999_999]},
      {{:timestamp, :us, nil}, [~N[2026-01-01 00:00:00.000001]]},
      {{:timestamp, :ms, "UTC"}, [~U[2026-01-01 00:00:00.001Z], -1]},
      {{:list, {:nullable, :i64}}, [[], [1, nil], [2]]},
      {{:struct, [{"é", {:nullable, :i64}}, {"日", :utf8}]}, [%{"é" => nil, 日: "x"}]}
    ]

    bad = [
      {:i8, 128, :overflow},
      {:u8, -1, :overflow},
      {:i64, 1.0, :schema_mismatch},
      {:f32, 1.0e300, :overflow},
      {:bool, :nope, :schema_mismatch},
      {:utf8, <<255>>, :schema_mismatch},
      {:utf8, true, :schema_mismatch},
      {:uuid, "short", :schema_mismatch},
      {{:decimal, 5, 2}, 100_000, :overflow},
      {{:date, :days}, ~T[10:00:00], :schema_mismatch},
      {{:list, :i64}, 1, :schema_mismatch},
      {{:list, :i64}, [1 | 2], :schema_mismatch},
      {{:fixed_size_list, :i64, 2}, [1], :schema_mismatch},
      {{:struct, [a: :i64]}, %{b: 1}, :schema_mismatch},
      {{:struct, [a: :i64]}, %{a: 1, b: 1}, :schema_mismatch},
      {{:struct, [a: :i64]}, [], :schema_mismatch}
    ]

    # Ways to put values below a type, with nulls beside them.
    around = [
      {&{:struct, [x: &1, n: :i64]}, &%{x: &1, n: 1}, &%{"x" => &1, "n" => 1}},
      {&{:list, &1}, &[&1, &1], &[&1, &1]},
      {&{:fixed_size_list, &1, 2}, &[&1, &1], &[&1, &1]},
      {&{:list, {:nullable, {:struct, [x: &1]}}}, &[nil, %{x: &1}], &[nil, %{"x" => &1}]},
      {&{:struct, [x: {:nullable, {:fixed_size_list, &1, 1}}]}, &%{x: [&1]}, &%{"x" => [&1]}}
    ]

    for {type, values} <- good, {dtype, put, result} <- around do
      flat = values |> Array.from_list!(dtype: type) |> Array.to_list!()
      wrapped = Array.from_list!(Enum.map(values, put), dtype: dtype.(type))
      assert Array.to_list!(wrapped) == Enum.map(flat, result)

      # Nulls at both levels, first, last and between.
      nullable = {:nullable, dtype.({:nullable, type})}
      input = [nil, put.(nil)] ++ Enum.flat_map(values, &[put.(&1), nil]) ++ [put.(nil)]
      output = [nil, result.(nil)] ++ Enum.flat_map(flat, &[result.(&1), nil]) ++ [result.(nil)]
      array = Array.from_list!(input, dtype: nullable)
      assert Array.to_list!(array) == output
      # Written and read again, so that what lies below the nulls is sound too.
      assert {:binary, Array.to_binary!(array)} |> Vortex.read!() |> Array.to_list!() == output
      table = Array.from_rows!(Enum.map(input, &%{v: &1}), schema: [v: nullable])
      assert Array.to_list!(table[:v]) == output
    end

    for {type, value, code} <- bad ++ Enum.map(good, &{elem(&1, 0), nil, :schema_mismatch}),
        {dtype, put, _} <- around do
      {_, [fine | _]} = Enum.find(good, {type, [nil]}, &(elem(&1, 0) == type))
      rows = [put.(value)]

      assert {:error, %Error{code: ^code, details: %{row: 0}}} =
               Array.from_list(rows, dtype: dtype.(type))

      if fine != nil do
        assert {:error, %Error{code: ^code, details: %{row: 2, field: "v"}}} =
                 Array.from_columns([v: [put.(fine), put.(fine) | rows]],
                   schema: [v: dtype.(type)]
                 )
      end
    end

    # Times of day below a type are checked even as integers.
    for {unit, day} <- [seconds: 86_400, ms: 86_400_000, us: 86_400_000_000],
        count <- [-1, day] do
      type = [dtype: {:list, {:time, unit}}]
      assert {:error, %Error{code: :schema_mismatch}} = Array.from_list([[0, count]], type)
      assert {:ok, _} = Array.from_list([[0, day - 1]], type)
    end

    # A column that lacks a value in some rows, and more elements than fit into the first buffer.
    rows = for i <- 1..5000, do: if(rem(i, 7) == 0, do: %{}, else: %{v: [%{i: i}, %{i: -i}]})

    table =
      Array.from_rows!(rows,
        schema: [v: {:nullable, {:list, {:struct, [i: :i64]}}}],
        missing: nil
      )

    assert Array.to_list!(table[:v]) ==
             Enum.map(rows, &(&1[:v] && Enum.map(&1.v, fn %{i: i} -> %{"i" => i} end)))
  end

  test "nested values count toward the size of a call" do
    native = &Vortex.Native.array_from_list(List.duplicate(&1, &2), &3)
    text = %{a: String.duplicate("x", 10_000)}
    assert {:ok, _} = native.(text, 6689, {:struct, [{"a", :utf8}]})
    assert {:error, {:resource_limit, nil, 6689}} = native.(text, 6690, {:struct, [{"a", :utf8}]})
    lists = {:list, {:list, :binary}}
    assert {:ok, _} = native.([[text.a]], 6678, lists)
    assert {:error, {:resource_limit, nil, 6678}} = native.([[text.a]], 6679, lists)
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
