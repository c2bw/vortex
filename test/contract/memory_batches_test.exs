defmodule Vortex.MemoryBatchesTest do
  use ExUnit.Case, async: true
  alias Vortex.{Array, Error, Expr}

  @moduletag :tmp_dir

  defp offsets(values) do
    values
    |> Enum.scan(0, &(byte_size(&1) + &2))
    |> then(&[0 | &1])
    |> Enum.map_join(&<<&1::32-native>>)
  end

  describe "aggregate from the footer" do
    test "gives what reading the rows gives", %{tmp_dir: dir} do
      long = String.duplicate("é", 200)

      columns = [
        int: {:i64, [3, -7, 5, 0]},
        gaps: {{:nullable, :i32}, [nil, 4, nil, -2]},
        none: {{:nullable, :i64}, [nil, nil, nil, nil]},
        float: {:f64, [1.5, :nan, -0.0, 0.0]},
        nans: {:f64, [:nan, :nan, :nan, :nan]},
        infinite: {{:nullable, :f64}, [:infinity, nil, 1.0, :neg_infinity]},
        text: {:utf8, [long <> "b", long <> "a", "z", long <> "c"]},
        flag: {:bool, [true, false, true, true]},
        day: {{:date, :days}, [~D[2024-02-29], ~D[1969-12-31], ~D[2000-01-01], ~D[2030-01-01]]},
        price: {{:decimal, 10, 2}, Enum.map(~w(1.50 -2.25 0.00 9.99), &Decimal.new/1)}
      ]

      table =
        Array.from_columns!(
          for {name, {dtype, values}} <- columns,
              do: {name, Array.from_list!(values, dtype: dtype)}
        )

      path = Path.join(dir, "a.vortex")
      Vortex.write!(path, table)
      file = Vortex.open!(path)

      for {name, _} <- columns do
        aggregates = [
          rows: :count,
          count: {:count, name},
          nulls: {:null_count, name},
          min: {:min, name},
          max: {:max, name}
        ]

        # A condition that all rows meet makes it read them.
        read = Vortex.filter(file, Expr.gte(Expr.col("int"), -100))
        assert Vortex.aggregate!(file, aggregates) == Vortex.aggregate!(read, aggregates)
        assert Vortex.aggregate!(file, aggregates).rows == 4
      end

      # Selections, ranges, limits and computed columns are not the column of the footer.
      renamed = Vortex.select(file, int: Expr.col("gaps"))
      assert Vortex.aggregate!(renamed, m: {:max, :int}, n: {:count, :int}) == %{m: 4, n: 2}
      assert Vortex.aggregate!(Vortex.limit(file, 2), m: {:max, :int}, n: :count) == %{m: 3, n: 2}
      doubled = Vortex.select(file, int: Expr.multiply(Expr.col("int"), 2))
      assert Vortex.aggregate!(doubled, m: {:max, :int}) == %{m: 10}
      assert Vortex.aggregate!(file, m: {:max, :int}, s: {:sum, :int}) == %{m: 5, s: 1}
    end
  end

  describe "repeated text" do
    test "converts dictionaries and constants with nulls, in chunks and slices", %{tmp_dir: dir} do
      hosts = for n <- 0..19_999, do: if(rem(n, 7) == 0, do: nil, else: "host_#{rem(n, 13)}")
      same = List.duplicate("the same text in every row", 20_000)
      path = Path.join(dir, "t.vortex")

      Vortex.write!(
        path,
        Array.from_columns!(
          host: hosts,
          same: same,
          none: Array.from_list!(List.duplicate(nil, 20_000), dtype: {:nullable, :utf8})
        )
      )

      read = Vortex.read!(path)
      table = Array.concat!([read, read])
      expected = hosts ++ hosts
      columns = Array.to_columns!(table)
      assert columns["host"] == expected
      assert columns["same"] == same ++ same
      assert Enum.all?(columns["none"], &is_nil/1)

      host = Array.child!(table, "host")
      assert Array.to_list!(host) == expected

      assert Array.to_list!(Array.slice!(host, 9_999, 15_000)) ==
               Enum.slice(expected, 9_999, 15_000)

      # Shared terms still count as often as they appear.
      text = Array.child!(table, "same")
      assert {:error, %Error{code: :resource_limit}} = Array.to_list(text, max_bytes: 2_000_000)
      assert length(Array.to_list!(text, max_bytes: 40_000 * (32 + 26))) == 40_000
    end
  end

  test "divides by a constant as Elixir does" do
    values = [0, 1, -1, 6, 7, -7, 9_223_372_036_854_775_807, -9_223_372_036_854_775_808, nil]
    array = Array.from_columns!(n: Array.from_list!(values, dtype: {:nullable, :i64}))

    for divisor <- [1, 2, 3, -3, 7, 3_600_000_000, 9_223_372_036_854_775_807] do
      expected = Enum.map(values, &(&1 && div(&1, divisor)))
      divided = Array.evaluate!(array, Expr.divide(Expr.col("n"), divisor))
      assert Array.to_list!(divided) == expected
    end

    # The least integer has no positive counterpart.
    for divisor <- [0, -1] do
      divided = Array.evaluate!(array, Expr.divide(Expr.col("n"), divisor))
      assert {:error, %Error{}} = Array.to_list(divided)
    end

    constant = Array.evaluate!(array, Expr.divide(Expr.lit(-7, :i64), 2))
    assert Array.to_list!(constant) == List.duplicate(-3, 9)
  end

  describe "sort and is_sorted" do
    test "agree with Elixir on runs, duplicates, nulls and directions" do
      :rand.seed(:exsss, {4, 5, 6})

      for rows <- [0, 1, 2, 1023, 1024, 1025, 5000], runs <- [1, 2, 5, 200] do
        size = max(div(rows, runs), 1)

        pairs =
          for(_ <- 1..rows//1, do: {:rand.uniform(max(div(rows, 3), 1)), :rand.uniform(5) - 3})
          |> Enum.chunk_every(size)
          |> Enum.flat_map(&Enum.sort/1)

        {a, b} = Enum.unzip(pairs)
        ids = Enum.to_list(0..(rows - 1)//1)

        table =
          Array.from_columns!(
            a: Array.from_list!(a, dtype: :i64),
            b: Array.from_list!(b, dtype: :i64),
            id: Array.from_list!(ids, dtype: :i64)
          )

        expected = Enum.zip(pairs, ids) |> Enum.sort_by(fn {pair, _} -> pair end)
        sorted = Array.sort!(table, ["a", "b"])
        assert Array.to_columns!(sorted)["id"] == Enum.map(expected, &elem(&1, 1))

        assert Array.is_sorted!(table, ["a", "b"]) == (pairs == Enum.sort(pairs))
        assert Array.is_sorted!(sorted, ["a", "b"])
        unique = length(Enum.uniq(pairs)) == rows
        assert Array.is_sorted!(sorted, ["a", "b"], strict: true) == unique
        assert Array.is_sorted!(sorted, ["a", "b", "id"], strict: true)

        mixed = Array.sort!(table, desc: "a", asc: "b")
        by = Enum.sort_by(Enum.zip(pairs, ids), fn {{a, b}, _} -> {-a, b} end)
        assert Array.to_columns!(mixed)["id"] == Enum.map(by, &elem(&1, 1))
        assert Array.is_sorted!(mixed, desc: "a", asc: "b")
      end
    end

    test "one row out of place is found anywhere, also with other types" do
      for at <- [1, 1022, 1023, 1024, 1025, 2999] do
        values = List.replace_at(Enum.to_list(1..3000), at, 0)

        for dtype <- [:i64, :u16, {:nullable, :i64}] do
          array = Array.from_list!(values, dtype: dtype)
          refute Array.is_sorted!(array)
          refute Array.is_sorted!(Array.from_columns!(a: array, b: array), ["a", "b"])
        end
      end

      null = &Array.from_list!(&1, dtype: {:nullable, &2})
      assert Array.is_sorted!(null.([1, 2, nil, nil], :i64))
      refute Array.is_sorted!(null.([nil, 1], :i64))
      assert Array.is_sorted!(null.([2, 1, nil], :i64), desc: Expr.root())
      refute Array.is_sorted!(null.([1, nil, nil], :i64), Expr.root(), strict: true)
      assert Array.is_sorted!(null.(["a", "a long text, not inline", nil], :utf8))
      refute Array.is_sorted!(null.(["b", "a"], :utf8))

      floats = Array.from_list!([1.0, :nan, -1.0, :infinity], dtype: :f64)
      assert Array.is_sorted!(Array.sort!(floats))
      assert {:error, %Error{operation: :is_sorted}} = Array.is_sorted(floats, "x")
      assert_raise ArgumentError, fn -> Array.is_sorted(floats, Expr.root(), strict: 1) end
    end

    test "a sorted table in chunks, and chunks that overlap", %{tmp_dir: dir} do
      part = fn from ->
        Array.from_columns!(
          at: Enum.to_list(from..(from + 9_999)),
          seq: Enum.to_list(1..10_000),
          host: for(n <- 1..10_000, do: "host_#{rem(n, 3)}")
        )
      end

      path = Path.join(dir, "s.vortex")
      Vortex.write!(path, part.(0))
      parts = [Vortex.read!(path), part.(5_000), part.(5_000), part.(15_000)]
      table = Array.concat!(parts)
      columns = Array.to_columns!(Array.sort!(table, ["at", "seq"]))

      rows =
        Enum.flat_map(parts, fn part ->
          part = Array.to_columns!(part)
          Enum.zip([part["at"], part["seq"], part["host"]])
        end)

      assert Enum.zip([columns["at"], columns["seq"], columns["host"]]) ==
               Enum.sort_by(rows, fn {at, seq, _} -> {at, seq} end)

      # Rows in order are not decoded.
      read = hd(parts)
      sorted = Array.sort!(read, ["at", "seq"])
      host = &Array.encoding(Array.child!(&1, "host"))
      assert host.(read) == "vortex.dict"
      assert host.(sorted) == "vortex.dict"

      # Others are put in place, but dictionaries stay.
      sorted = Array.sort!(read, desc: "seq")
      assert host.(sorted) == "vortex.dict"
      assert Array.encoding(Array.child!(sorted, "at")) == "vortex.primitive"

      assert Array.to_columns!(sorted) ==
               Map.new(Array.to_columns!(read), fn {name, list} -> {name, Enum.reverse(list)} end)

      ordered = Array.concat!([part.(0), part.(10_000)])
      assert Array.to_columns!(Array.sort!(ordered, "at")) == Array.to_columns!(ordered)
    end
  end

  test "sort moves the values of every type, also of rows that were taken or sliced before" do
    count = 20_000
    :rand.seed(:exsss, {4, 5, 6})
    some = fn value -> fn n -> if rem(n, 7) > 0, do: value.(n) end end
    at = fn n -> DateTime.add(~U[2026-12-21 00:00:00.000000Z], n) end
    uuid = &("00000000-0000-0000-0000-" <> String.pad_leading("#{&1}", 12, "0"))

    values = [
      bool: {&(rem(&1, 3) == 0), :bool},
      small: {some.(&rem(&1, 100)), {:nullable, :u8}},
      float: {&(&1 / 3), :f64},
      text: {some.(&"text number #{&1}"), {:nullable, :utf8}},
      decimal: {&Decimal.new(1, &1, -2), {:decimal, 30, 2}},
      at: {some.(at), {:nullable, {:timestamp, :us, "UTC"}}},
      uuid: {uuid, :uuid},
      list: {some.(&Enum.to_list(1..rem(&1, 4)//1)), {:nullable, {:list, :i64}}},
      nested: {some.(&%{"a" => &1, "b" => "b#{&1}"}), {:nullable, {:struct, a: :i64, b: :utf8}}},
      same: {fn _ -> "same" end, :utf8}
    ]

    table =
      Array.from_columns!(
        [key: Enum.map(1..count, fn _ -> :rand.uniform(1_000_000) end)] ++
          for {name, {value, dtype}} <- values do
            {name, 1..count |> Enum.map(value) |> Array.from_list!(dtype: dtype)}
          end
      )

    some_rows = Enum.map(1..count, fn _ -> :rand.uniform(count) - 1 end)
    sliced = Array.slice!(table, 5_000, 10_000)
    chunks = Array.concat!([sliced, table])

    for table <- [table, Array.take!(table, some_rows), sliced, chunks, Array.slice!(table, 7, 1)] do
      expected = table |> Array.to_rows!() |> Enum.sort_by(& &1["key"])
      sorted = Array.sort!(table, :key)
      assert Array.to_rows!(sorted) == expected
      assert Array.dtype(sorted) == Array.dtype(table)

      assert Array.to_list!(Array.sort!(Array.child!(table, "key"))) ==
               Enum.map(expected, & &1["key"])
    end
  end

  test "a sorted table takes little more memory than its columns, however well they compress" do
    count = 400_000
    {:ok, key} = Array.from_buffer(:crypto.strong_rand_bytes(count * 8), :i64)
    row = Array.compress!(Array.from_list!(Enum.to_list(1..count), dtype: :i64))
    assert row.nbytes < 1_000_000

    # Alone, each of these columns would take 3.2 MB in place.
    for columns <- [15, 100] do
      table = Array.from_columns!([{"k", key} | for(i <- 1..columns, do: {"c#{i}", row})])
      sorted = Array.sort!(table, "k")
      assert sorted.nbytes < 70_000_000
      assert Array.is_sorted!(sorted, "k")
      rows = Array.to_list!(Array.child!(sorted, "c#{columns}"))
      assert rows == Array.to_list!(Array.child!(sorted, "c1"))
      assert Enum.sort(rows) == Enum.to_list(1..count)
    end

    # Fifteen wide ones are over the limit of a table, though none is alone.
    runs = for n <- 1..count, do: Decimal.new(div(n, 5_000))
    wide = Array.from_list!(runs, dtype: {:decimal, 60, 0})
    wide = Array.compress!(wide)
    assert wide.nbytes < 1_000_000
    table = Array.from_columns!([{"k", key} | for(i <- 1..15, do: {"c#{i}", wide})])
    assert Array.sort!(table, "k").nbytes < 100_000_000
  end

  test "sort puts the rows of up to 16 columns in place", %{tmp_dir: dir} do
    count = 20_000
    numbers = Enum.map(1..count, &rem(&1 * 7_919, count))
    nullable = Enum.map(numbers, &if(rem(&1, 5) > 0, do: &1))
    text = Enum.map(numbers, &if(rem(&1, 5) > 0, do: "a longer text #{&1}"))
    at = Enum.map(numbers, &DateTime.add(~U[2026-12-21 00:00:00Z], &1))
    same = Enum.map(numbers, &"city #{rem(&1, 9)}")

    own =
      for {name, list} <- [{"k", numbers}, {"n", nullable}, {"t", text}, {"at", at}, {"d", same}],
          do: {name, Array.from_list!(list)}

    number = Array.from_list!(numbers)
    encoding = fn table, name -> Array.encoding(Array.child!(table, name)) end

    for columns <- [16, 17, 24] do
      others = for i <- 5..(columns - 1)//1, do: {"c#{i}", number}
      nested = Array.from_columns!(others)

      # A nested table counts with its columns.
      tables = [
        flat: own ++ others,
        nested: own ++ [{"in", nested}]
      ]

      for {name, table} <- tables do
        table = Array.from_columns!(table)
        path = Path.join(dir, "#{name}-#{columns}.vortex")
        sorted = Array.sort!(table, "k")
        expected = if columns > 16, do: "vortex.dict", else: "vortex.primitive"
        assert encoding.(sorted, "k") == expected
        if columns <= 16, do: assert(Array.child!(sorted, "n").nbytes < count * 9)

        assert :ok = Vortex.write(path, sorted)
        columns = Array.to_columns!(sorted, max_bytes: 1_000_000_000)
        assert columns["k"] == Enum.sort(numbers)

        assert columns["t"] ==
                 Enum.map(0..(count - 1), &if(rem(&1, 5) > 0, do: "a longer text #{&1}"))

        assert Array.to_columns!(Vortex.read!(path), max_bytes: 1_000_000_000) == columns
      end
    end
  end

  test "sorted lists of a fixed size are in place too, and written in order", %{tmp_dir: dir} do
    count = 70_000
    numbers = Enum.map(1..count, &rem(&1 * 7_919, count))
    uuid = &("00000000-0000-0000-0000-" <> String.pad_leading("#{&1}", 12, "0"))
    pairs = Enum.map(numbers, &[&1, -&1])
    structs = Enum.map(numbers, &[%{"a" => &1, "b" => "a longer inner text #{&1}"}])

    own = [
      {"k", numbers},
      {"u", Array.from_list!(Enum.map(numbers, uuid), dtype: :uuid)},
      {"v", Array.from_list!(pairs, dtype: {:fixed_size_list, :i64, 2})},
      {"n",
       Array.from_list!(Enum.map(numbers, &if(rem(&1, 5) > 0, do: uuid.(&1))),
         dtype: {:nullable, :uuid}
       )},
      {"s",
       Array.from_list!(structs, dtype: {:fixed_size_list, {:struct, [a: :i64, b: :utf8]}, 1})}
    ]

    for others <- [0, 16] do
      table = Array.from_columns!(own ++ for(i <- 1..others//1, do: {"c#{i}", numbers}))
      sorted = Array.sort!(table, "k")
      path = Path.join(dir, "lists-#{others}.vortex")

      # The elements alone, without the numbers of the rows they would be taken from.
      if others == 0 do
        assert Array.child!(sorted, "u").nbytes == count * 16
        assert Array.child!(sorted, "v").nbytes == count * 16
      end

      assert :ok = Vortex.write(path, sorted)

      for result <- [sorted, Vortex.read!(path)] do
        columns = Array.to_columns!(result, max_bytes: 1_000_000_000)
        assert columns["k"] == Enum.to_list(0..(count - 1))
        assert columns["u"] == Enum.map(0..(count - 1), uuid)
        assert columns["n"] == Enum.map(0..(count - 1), &if(rem(&1, 5) > 0, do: uuid.(&1)))
        assert columns["v"] == Enum.map(0..(count - 1), &[&1, -&1])

        assert columns["s"] ==
                 Enum.map(0..(count - 1), &[%{"a" => &1, "b" => "a longer inner text #{&1}"}])
      end
    end
  end

  test "search_sorted agrees with a count of the rows before" do
    ints = Enum.sort(for _ <- 1..500, do: :rand.uniform(200) * 2)
    floats = [:neg_infinity, -1.5, -0.0, 0.0, 2.0, :infinity]

    for array <- [
          Array.from_list!(ints, dtype: :i64),
          Array.compress!(Array.from_list!(ints, dtype: :i64)),
          Array.concat!([
            Array.from_list!(Enum.take(ints, 77), dtype: :i64),
            Array.from_list!(Enum.drop(ints, 77), dtype: :i64)
          ])
        ],
        value <- [-1, 0, 2, 3, 200, 399, 400, 401] do
      assert Array.search_sorted!(array, value) == Enum.count(ints, &(&1 < value))
      assert Array.search_sorted!(array, value, side: :right) == Enum.count(ints, &(&1 <= value))
    end

    floats = Array.from_list!(floats, dtype: :f64)
    assert Array.search_sorted!(floats, 0.0) == 2
    assert Array.search_sorted!(floats, -0.0, side: :right) == 4
    text = Array.from_list!(["a", "b", "b", "c", nil], dtype: {:nullable, :utf8})
    assert Array.search_sorted!(text, "b") == 1
    assert Array.search_sorted!(text, "b", side: :right) == 3
    assert Array.search_sorted!(text, "z", side: :right) == 4
    assert Array.search_sorted!(text, nil) == 4
    assert Array.search_sorted!(Array.from_list!([], dtype: :i64), 1) == 0

    assert {:error, %Error{operation: :search_sorted}} = Array.search_sorted(text, 1)
    assert_raise ArgumentError, fn -> Array.search_sorted(text, "b", side: :middle) end
  end

  describe "text from buffers" do
    test "round-trips short, long, empty and null values" do
      values = ["", "short", "twelve bytes", "thirteen byte", String.duplicate("é€", 50), ""]
      data = Enum.join(values)

      for dtype <- [:utf8, :binary] do
        array = Array.from_buffer!(data, dtype, offsets: offsets(values))
        assert Array.dtype(array) == dtype
        expected = Array.to_list!(Array.from_list!(values, dtype: dtype))
        assert Array.to_list!(array) == expected

        nullable =
          Array.from_buffer!(data, {:nullable, dtype},
            offsets: offsets(values),
            validity: <<1, 1, 0, 1, 0, 1>>
          )

        assert Array.to_list!(nullable) ==
                 expected |> List.replace_at(2, nil) |> List.replace_at(4, nil)

        # A part of a larger buffer, as Arrow allows.
        <<_::binary-size(4), rest::binary>> = offsets(values)
        assert Array.to_list!(Array.from_buffer!(data, dtype, offsets: rest)) == tl(expected)
      end

      assert Array.to_list!(Array.from_buffer!("", :utf8, offsets: <<0::32>>)) == []
    end

    test "rejects damaged input" do
      at = fn list -> Enum.map_join(list, &<<&1::32-native>>) end

      for {data, dtype, opts} <- [
            {"abc", :utf8, [offsets: ""]},
            {"abc", :utf8, [offsets: <<0, 0, 0>>]},
            {"abc", :utf8, [offsets: at.([0, 4])]},
            {"abc", :utf8, [offsets: at.([0, 2, 1, 3])]},
            {"abc", :utf8, [offsets: at.([0, 9, 3])]},
            {"abc", :utf8, [offsets: at.([3, 0])]},
            {"abc", :utf8, [offsets: at.([0, 4_294_967_295])]},
            {"é", :utf8, [offsets: at.([0, 1, 2])]},
            {<<255>>, :utf8, [offsets: at.([0, 1])]},
            {"abc", :utf8, [offsets: at.([0, 3]), validity: <<1>>, extra: false]},
            {"abc", {:nullable, :utf8}, [offsets: at.([0, 3]), validity: <<1, 1>>]},
            {"abc", :i64, [offsets: at.([0, 3])]}
          ] do
        case opts[:extra] do
          nil -> assert {:error, %Error{}} = Array.from_buffer(data, dtype, opts)
          false -> assert_raise ArgumentError, fn -> Array.from_buffer(data, dtype, opts) end
        end
      end

      assert {:error, %Error{}} =
               Array.from_buffer("abc", :utf8, offsets: at.([0, 3]), validity: <<0>>)

      assert_raise ArgumentError, fn -> Array.from_buffer("abc", :utf8, offsets: [0, 3]) end
    end
  end

  test "filters by an expression as by its mask" do
    table = Array.from_columns!(n: [1, nil, 3, 4], s: ["a", "b", "c", "d"])
    condition = Expr.gt(Expr.col("n"), 1)
    expected = %{"n" => [3, 4], "s" => ["c", "d"]}
    assert Array.to_columns!(Array.filter!(table, condition)) == expected
    assert Array.to_columns!(Array.filter!(table, Array.evaluate!(table, condition))) == expected

    unknown = Expr.gt(Expr.col("x"), 1)
    assert Array.filter(table, unknown) == Array.evaluate(table, unknown)
    assert {:error, %Error{operation: :filter}} = Array.filter(table, Expr.col("n"))
  end

  test "groups arrays in chunks, with dictionaries, as Elixir does", %{tmp_dir: dir} do
    :rand.seed(:exsss, {7, 8, 9})

    part = fn rows, names ->
      for _ <- 1..rows do
        name = Enum.at(names, :rand.uniform(length(names)) - 1)
        %{at: :rand.uniform(100_000), host: name, usage: :rand.uniform(1000)}
      end
    end

    # Text of up to 12 bytes, and longer text that begins alike.
    long = for n <- 1..40, do: "a long name of a host #{n}"
    parts = [part.(6000, ["a", "b", nil]), part.(5000, ["b", nil | long]), part.(3, ["c"])]

    arrays =
      for {rows, index} <- Enum.with_index(parts) do
        path = Path.join(dir, "g#{index}.vortex")
        schema = [at: :i64, host: {:nullable, :utf8}, usage: :i64]
        Vortex.write!(path, Array.from_rows!(rows, schema: schema))
        Vortex.read!(path)
      end

    window = Expr.divide(Expr.col("at"), 10_000)
    table = Array.concat!(arrays)

    expected =
      parts
      |> Enum.concat()
      |> Enum.group_by(&{div(&1.at, 10_000), &1.host}, & &1.usage)
      |> Map.new(fn {key, usage} -> {key, {length(usage), Enum.sum(usage)}} end)

    aggregates = [n: {:count, :usage}, s: {:sum, :usage}]

    for table <- [table, Array.canonicalize!(table), Array.compact!(table)] do
      groups =
        table |> Array.group_by!([{"w", window}, "host"], aggregates) |> Array.to_columns!()

      found =
        Enum.zip([groups["w"], groups["host"], groups["n"], groups["s"]])
        |> Map.new(fn {w, host, n, s} -> {{w, host}, {n, s}} end)

      assert found == expected
      assert length(groups["w"]) == map_size(expected)
    end

    first = Array.group_by!(table, ["host"], n: :count) |> Array.to_columns!()
    assert first["host"] == parts |> Enum.concat() |> Enum.map(& &1.host) |> Enum.uniq()
  end
end
