defmodule Vortex.GroupTest do
  use ExUnit.Case, async: true

  require Vortex
  alias Vortex.{Array, Error}

  @moduletag :tmp_dir

  @columns [
    region: ["eu", "us", nil, "eu", "us", nil],
    amount: [1, 2, 3, nil, 5, 6],
    ms: [1.5, :nan, 2.5, 3.0, nil, 4.0]
  ]

  defp open(columns, dir, opts \\ []) do
    path = Path.join(dir, "#{System.unique_integer([:positive])}.vortex")
    Vortex.write!(path, columns, opts)
    file = Vortex.open!(path)
    on_exit(fn -> Vortex.close(file) end)
    file
  end

  defp rows(array), do: Array.to_rows!(array)

  describe "group_by" do
    test "computes every aggregate per group, with a group for null", %{tmp_dir: dir} do
      groups =
        @columns
        |> open(dir)
        |> Vortex.group_by!(:region,
          rows: :count,
          known: {:count, :amount},
          unknown: {:null_count, :amount},
          total: {:sum, :amount},
          mean: {:mean, :amount},
          low: {:min, :ms},
          high: {:max, "ms"},
          first: {:first, :ms},
          last: {:last, :amount}
        )

      assert Vortex.Array.dtype(groups) ==
               {:struct,
                [
                  {"region", {:nullable, :utf8}},
                  {"rows", :u64},
                  {"known", :u64},
                  {"unknown", :u64},
                  {"total", {:nullable, :i64}},
                  {"mean", {:nullable, :f64}},
                  {"low", {:nullable, :f64}},
                  {"high", {:nullable, :f64}},
                  {"first", {:nullable, :f64}},
                  {"last", {:nullable, :i64}}
                ]}

      assert [eu, us, none] = rows(groups)

      assert eu == %{
               "region" => "eu",
               "rows" => 2,
               "known" => 1,
               "unknown" => 1,
               "total" => 1,
               "mean" => 1.0,
               "low" => 1.5,
               "high" => 3.0,
               "first" => 1.5,
               "last" => 1
             }

      assert %{"region" => "us", "total" => 7, "mean" => 3.5, "low" => nil, "last" => 5} = us
      assert us["first"] == :nan
      assert %{"region" => nil, "total" => 9, "low" => 2.5, "high" => 4.0} = none
    end

    test "takes several keys, computed keys and conditions", %{tmp_dir: dir} do
      file = open([a: [1, 1, 2, 2, 1], b: [true, false, true, true, true], c: 1..5], dir)

      assert file |> Vortex.group_by!([:a, :b], n: :count) |> rows() == [
               %{"a" => 1, "b" => true, "n" => 2},
               %{"a" => 1, "b" => false, "n" => 1},
               %{"a" => 2, "b" => true, "n" => 2}
             ]

      assert file
             |> Vortex.filter(Vortex.expr(c > 1))
             |> Vortex.group_by!([odd: Vortex.expr(c - div(c, 2) * 2)],
               total: {:sum, Vortex.expr(c * 10)}
             )
             |> rows() == [%{"odd" => 0, "total" => 60}, %{"odd" => 1, "total" => 80}]

      # Without aggregates: the distinct keys.
      assert file |> Vortex.group_by!(:a) |> Array.to_columns!() == %{"a" => [1, 2]}
    end

    test "names refer to selected fields and a limit applies first", %{tmp_dir: dir} do
      query =
        [a: [1, 2, 3, 4]] |> open(dir) |> Vortex.select(half: Vortex.expr(div(a, 2)))

      assert query |> Vortex.group_by!(:half, n: :count) |> Array.to_columns!() ==
               %{"half" => [0, 1, 2], "n" => [1, 2, 1]}

      assert query |> Vortex.limit(2) |> Vortex.group_by!(:half, n: :count) |> rows() ==
               [%{"half" => 0, "n" => 1}, %{"half" => 1, "n" => 1}]

      assert {:error, %Error{code: :invalid_expression}} = Vortex.group_by(query, :a, n: :count)
    end

    test "keeps the type of every kind of key and extreme", %{tmp_dir: dir} do
      uuids = ["550e8400-e29b-41d4-a716-446655440000", "00000000-0000-0000-0000-000000000001"]
      long = String.duplicate("long text ", 5)

      columns = [
        bool: {[true, false], :bool},
        u8: {[255, 0], :u8},
        i8: {[-128, 127], :i8},
        u64: {[18_446_744_073_709_551_615, 0], :u64},
        i64: {[-9_223_372_036_854_775_808, 1], :i64},
        f32: {[-1.5, 2.5], :f32},
        text: {[long <> "a", "short"], :utf8},
        bytes: {[<<255, 0>>, <<1>>], :binary},
        decimal: {[Decimal.new("-1.50"), Decimal.new("10.25")], {:decimal, 10, 2}},
        date: {[~D[2026-12-21], ~D[1969-01-01]], {:date, :days}},
        time: {[~T[10:00:00.000000], ~T[09:00:00.000000]], {:time, :us}},
        at:
          {[~U[2026-12-21 10:00:00.000Z], ~U[1960-01-01 00:00:00.000Z]], {:timestamp, :ms, "UTC"}},
        uuid: {uuids, :uuid}
      ]

      schema = for {name, {_, dtype}} <- columns, do: {name, dtype}

      file =
        open(for({name, {values, _}} <- columns, do: {name, values ++ values}), dir,
          schema: schema
        )

      for {name, {values, dtype}} <- columns do
        groups = Vortex.group_by!(file, name, n: :count, low: {:min, name}, last: {:last, name})
        result = Array.to_columns!(groups)

        assert result[to_string(name)] == values
        assert result["n"] == [2, 2]
        assert result["low"] == values
        assert result["last"] == values
        assert {:struct, [{_, ^dtype} | _]} = Array.dtype(groups)

        both = %{low: {:min, name}, high: {:max, name}}
        assert {:ok, %{low: low, high: high}} = Vortex.aggregate(file, both)
        assert Enum.sort([low, high]) == Enum.sort(values)
        if name != :uuid, do: assert({:ok, low} == Vortex.min(file, name))
        if name != :uuid, do: assert({:ok, high} == Vortex.max(file, name))
      end
    end

    test "treats both zeros and all NaNs as one key", %{tmp_dir: dir} do
      file = open([x: [0.0, -0.0, :nan, :nan, 1.0]], dir)

      assert file |> Vortex.group_by!(:x, n: :count) |> Array.to_columns!() |> Map.get("n") == [
               2,
               2,
               1
             ]
    end

    test "agrees with Elixir on many groups across batches", %{tmp_dir: dir} do
      :rand.seed(:exsss, {1, 2, 3})
      rows = 40_000
      keys = for _ <- 1..rows, do: "key-#{:rand.uniform(5_000)}-of-some-length"
      values = for _ <- 1..rows, do: :rand.uniform(1000)
      file = open([key: keys, value: values], dir)

      expected =
        Enum.zip(keys, values)
        |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
        |> Map.new(fn {key, values} ->
          {key,
           {length(values), Enum.sum(values), Enum.min(values), hd(values), List.last(values)}}
        end)

      groups =
        Vortex.group_by!(file, :key,
          n: :count,
          sum: {:sum, :value},
          min: {:min, :value},
          first: {:first, :value},
          last: {:last, :value}
        )

      actual =
        Map.new(
          rows(groups),
          &{&1["key"], {&1["n"], &1["sum"], &1["min"], &1["first"], &1["last"]}}
        )

      assert actual == expected
      assert groups |> Array.to_columns!() |> Map.get("key") == Enum.uniq(keys)
    end

    test "limits the groups and their size", %{tmp_dir: dir} do
      file = open([id: 1..1000], dir)

      assert {:error, %Error{code: :resource_limit} = error} =
               Vortex.group_by(file, :id, [n: :count], max_rows: 10)

      assert error.message =~ "max_rows"

      assert {:error, %Error{code: :resource_limit}} =
               Vortex.group_by(file, :id, [], max_bytes: 100)
    end

    test "explains what it cannot do", %{tmp_dir: dir} do
      file = open([tags: [["a"], []], name: ["x", "y"]], dir)

      assert {:error, %Error{code: :unsupported_type} = error} =
               Vortex.group_by(file, :tags, n: :count)

      assert error.message =~ "group by numbers"

      assert {:error, %Error{code: :unsupported_operation}} =
               Vortex.aggregate(file, n: {:sum, :name})

      assert {:error, %Error{code: :invalid_expression}} = Vortex.group_by(file, :nope, n: :count)

      table = Vortex.read!(file)

      for {name, spec, message} <- [
            {:mid, {:median, :name},
             ~s|field "mid": medians and quantiles need numbers, and "name"|},
            {:dev, {:stddev, Vortex.expr(name)}, "stddev needs numbers, and the expression"},
            {:top, {:max, :tags}, ~s|"tags" has no order|},
            {:all, {:count_distinct, :tags}, ~s|"tags" holds lists|},
            {:some, {:count, where: Vortex.expr(name)}, "where: is not a boolean"}
          ],
          source <- [file, table] do
        module = if source == file, do: Vortex, else: Array

        assert {:error, %Error{operation: :aggregate} = error} =
                 module.aggregate(source, [{:rows, :count}, {name, spec}])

        assert error.message =~ message
      end

      for result <- [
            Vortex.group_by(file, :name, [n: :count], order_by: [desc: :total]),
            Array.group_by(table, :name, [n: :count], order_by: [desc: :total])
          ] do
        assert {:error, %Error{code: :invalid_expression, operation: :group_by} = error} = result
        assert error.message =~ ~s|no field "total"|
        assert error.message =~ "names of the result: name, n"
      end

      assert {:error, %Error{operation: :sort}} = Array.sort(table, :nope)

      for {:error, error} <- [Array.sort(table, :tags), Vortex.top(file, 1, :tags)] do
        assert error.message =~ "sort by numbers"
      end

      assert {:error, error} = Vortex.group_by(file, [:name, :tags], n: :count)
      assert error.message =~ ~s|field "tags": lists and structs cannot be keys|

      assert_raise ArgumentError, ~r/expected aggregates such as/, fn ->
        Vortex.aggregate(file, n: {:mode, :name})
      end

      assert_raise ArgumentError, ~r/duplicate name/, fn ->
        Vortex.group_by(file, :name, name: :count)
      end

      assert_raise ArgumentError, ~r/use aggregate/, fn ->
        apply(Vortex, :group_by, [file, [], [n: :count]])
      end

      assert_raise ArgumentError, ~r/name a computed key/, fn ->
        Vortex.group_by(file, Vortex.expr(name))
      end
    end
  end

  describe "aggregate" do
    test "returns the names as given", %{tmp_dir: dir} do
      file = open(@columns, dir)

      assert Vortex.aggregate!(file, %{
               "rows" => :count,
               total: {:sum, :amount},
               mean: {:mean, :ms}
             }) ==
               %{"rows" => 6, total: 17, mean: 2.75}

      assert Vortex.aggregate!(file, rows: :count) == %{rows: 6}
    end

    test "has a result for no rows", %{tmp_dir: dir} do
      none = @columns |> open(dir) |> Vortex.filter(Vortex.expr(amount > 100))

      assert Vortex.aggregate!(none, rows: :count, sum: {:sum, :amount}, max: {:max, :region}) ==
               %{rows: 0, sum: nil, max: nil}

      assert none |> Vortex.group_by!(:region, rows: :count) |> Array.length() == 0
    end

    test "reports an overflow and adds decimals exactly", %{tmp_dir: dir} do
      file =
        open(
          [
            big: List.duplicate(9_223_372_036_854_775_807, 2),
            money: [Decimal.new("0.10"), Decimal.new("0.20")]
          ],
          dir
        )

      assert {:error, %Error{code: :overflow}} = Vortex.aggregate(file, sum: {:sum, :big})

      assert %{sum: sum, mean: mean} =
               Vortex.aggregate!(file, sum: {:sum, :money}, mean: {:mean, :money})

      assert Decimal.equal?(sum, Decimal.new("0.30"))
      assert_in_delta mean, 0.15, 1.0e-12
      assert {:ok, ^sum} = Vortex.sum(file, :money)
    end
  end

  describe "repeated values" do
    # Runs of equal keys, with nulls between them and values that come back later.
    setup %{tmp_dir: dir} do
      :rand.seed(:exsss, {28, 12, 2026})

      rows =
        fn ->
          number = :rand.uniform(6_000)
          text = if rem(number, 9) > 0, do: "a longer text, number #{number}"
          few = Enum.random([nil, "", "x", "some longer text"])
          %{user: if(rem(number, 11) > 0, do: number), text: text, few: few}
        end
        |> Stream.repeatedly()
        |> Stream.flat_map(&List.duplicate(&1, :rand.uniform(12)))
        |> Stream.with_index(fn row, index -> Map.put(row, :at, index) end)
        |> Enum.take(50_000)

      text = {:nullable, :utf8}
      schema = [user: {:nullable, :i64}, text: text, few: text, at: :i64]
      %{source: open(Array.from_rows!(rows, schema: schema), dir), rows: rows}
    end

    test "are grouped by one or more keys", %{source: source, rows: rows} do
      for keys <- [[:user], [:user, :few], [:text, :user], [:few, :text]] do
        key = fn row -> Enum.map(keys, &row[&1]) end
        groups = Enum.group_by(rows, key, & &1.at)

        for table <- [
              Vortex.group_by!(source, keys, n: :count, last: {:last, :at}),
              source |> Vortex.read!() |> Array.group_by!(keys, n: :count, last: {:last, :at})
            ] do
          columns = Array.to_columns!(table)
          order = rows |> Enum.map(key) |> Enum.uniq()
          assert Enum.zip_with(Enum.map(keys, &columns[to_string(&1)]), & &1) == order
          assert columns["n"] == Enum.map(order, &length(groups[&1]))
          assert columns["last"] == Enum.map(order, &List.last(groups[&1]))
        end
      end
    end

    test "are added up and counted once for each group", %{source: source, rows: rows} do
      # The numbers of `user` repeat, those of `at` do not, and `few` has a handful of values.
      half = [where: Vortex.expr(at >= 25_003)]

      distinct = fn rows, key ->
        rows |> Enum.map(& &1[key]) |> Enum.uniq() |> Enum.count(& &1)
      end

      for key <- [:user, :few] do
        groups = Enum.group_by(rows, & &1[key])

        columns =
          source
          |> Vortex.group_by!(key,
            sum: {:sum, :at},
            max: {:max, :at},
            users: {:count_distinct, :user},
            texts: {:count_distinct, :text},
            rows: {:count_distinct, :at},
            late: {:count_distinct, :user, half}
          )
          |> Array.to_columns!()

        assert columns[to_string(key)] == rows |> Enum.map(& &1[key]) |> Enum.uniq()

        for {value, index} <- Enum.with_index(columns[to_string(key)]) do
          group = groups[value]
          late = Enum.filter(group, &(&1.at >= 25_003))

          assert Map.new(columns, fn {name, values} -> {name, Enum.at(values, index)} end) == %{
                   to_string(key) => value,
                   "sum" => group |> Enum.map(& &1.at) |> Enum.sum(),
                   "max" => List.last(group).at,
                   "users" => distinct.(group, :user),
                   "texts" => distinct.(group, :text),
                   "rows" => length(group),
                   "late" => distinct.(late, :user)
                 }
        end
      end
    end

    test "are counted once, also when a condition leaves out their first row", context do
      %{source: source, rows: rows} = context
      count = fn rows, key -> rows |> Enum.map(& &1[key]) |> Enum.uniq() |> Enum.count(& &1) end

      for from <- [0, 1, 25_003, 49_990, 50_000] do
        late = Enum.filter(rows, &(&1.at >= from))
        where = [where: Vortex.expr(at >= ^from)]

        assert Vortex.aggregate!(source,
                 few: {:count_distinct, :few, where},
                 text: {:count_distinct, :text, where},
                 all: {:count_distinct, :text},
                 longest: {:max, :text}
               ) == %{
                 few: count.(late, :few),
                 text: count.(late, :text),
                 all: count.(rows, :text),
                 longest: rows |> Enum.map(& &1.text) |> Enum.filter(& &1) |> Enum.max()
               }
      end
    end
  end

  describe "sums of a column plus constants" do
    import Vortex.Expr, only: [add: 2, subtract: 2, cast: 2, col: 1, gt: 2]

    test "are those of their rows", %{tmp_dir: dir} do
      rows =
        for row <- 1..5_000,
            do: %{x: if(rem(row, 7) > 0, do: rem(row, 300) - 150), k: rem(row, 3)}

      schema = [x: {:nullable, :i16}, k: :i64]
      file = open(Array.from_rows!(rows, schema: schema), dir)
      wide = cast(col("x"), {:nullable, :i64})

      # A mean, a median, a condition and a column that others read too.
      aggregates =
        [plain: {:sum, "x"}, mean: {:mean, add(wide, 4)}, low: {:min, add(wide, 2)}] ++
          [half: {:median, wide}, half_more: {:median, add(wide, 2)}] ++
          [some: {:sum, add(wide, 9), where: gt(col("x"), 0)}] ++
          [less: {:sum, subtract(wide, 1_000)}, short: {:sum, add(col("x"), 32_000)}] ++
          for(n <- 0..20, do: {"more#{n}", {:sum, add(wide, n)}})

      expected = fn rows ->
        values = for %{x: x} when x != nil <- rows, do: x
        {total, count} = {Enum.sum(values), length(values)}
        positive = Enum.filter(values, &(&1 > 0))
        sorted = Enum.sort(values)
        half = (Enum.at(sorted, div(count - 1, 2)) + Enum.at(sorted, div(count, 2))) / 2

        Map.merge(
          %{
            plain: total,
            mean: (total + 4 * count) / count,
            low: hd(sorted) + 2,
            half: half,
            half_more: half + 2,
            some: Enum.sum(positive) + 9 * length(positive),
            less: total - 1_000 * count,
            short: total + 32_000 * count
          },
          Map.new(0..20, &{"more#{&1}", total + &1 * count})
        )
      end

      assert Vortex.aggregate!(file, aggregates) == expected.(rows)

      groups = file |> Vortex.group_by!(:k, aggregates) |> rows()
      assert Enum.map(groups, & &1["k"]) == [1, 2, 0]

      for group <- groups do
        wanted = rows |> Enum.filter(&(&1.k == group["k"])) |> expected.()
        assert Map.delete(group, "k") == Map.new(wanted, fn {name, v} -> {to_string(name), v} end)
      end
    end

    test "still fail where a row overflows, even if the total would not", %{tmp_dir: dir} do
      file = open([x: [127, -100, nil]], dir, schema: [x: {:nullable, :i8}])
      assert Vortex.aggregate!(file, a: {:sum, add(col("x"), 0)}) == %{a: 27}
      assert Vortex.aggregate!(file, a: {:sum, subtract(col("x"), 28)}) == %{a: -29}

      for sum <- [add(col("x"), 1), subtract(col("x"), 29)] do
        assert {:error, %Error{code: :overflow}} = Vortex.aggregate(file, a: {:sum, sum})
        assert {:error, %Error{code: :overflow}} = Vortex.group_by(file, :x, a: {:sum, sum})
      end

      wide = cast(col("x"), {:nullable, :i64})
      assert Vortex.aggregate!(file, a: {:sum, add(wide, 1)}) == %{a: 29}
    end
  end

  describe "sort" do
    test "orders by several keys, nulls last, and keeps equal rows in order" do
      table = Array.from_columns!(a: [2, nil, 1, 2, 1], b: ["x", "y", nil, "a", "z"], i: 1..5)
      order = &(table |> Array.sort!(&1) |> Array.to_columns!() |> Map.get("i"))

      assert order.(:a) == [3, 5, 1, 4, 2]
      assert order.(desc: :a) == [1, 4, 3, 5, 2]
      assert order.([:a, :b]) == [5, 3, 4, 1, 2]
      assert order.(asc: :a, desc: "b") == [5, 3, 1, 4, 2]
      assert order.(Vortex.expr(0 - i)) == [5, 4, 3, 2, 1]
      assert {:error, %Error{code: :invalid_expression}} = Array.sort(table, :nope)
    end

    test "agrees with Elixir on every kind of value" do
      :rand.seed(:exsss, {4, 5, 6})
      long = String.duplicate("p", 20)

      for values <- [
            for(_ <- 1..500, do: :rand.uniform(200) - 100),
            for(_ <- 1..500, do: :rand.normal()),
            for(_ <- 1..500, do: long <> <<Enum.random(?a..?z), Enum.random(?a..?z)>>)
          ] do
        assert values |> Array.from_list!() |> Array.sort!() |> Array.to_list!() ==
                 Enum.sort(values)

        assert values
               |> Array.from_list!()
               |> Array.sort!(desc: Vortex.Expr.root())
               |> Array.to_list!() ==
                 Enum.sort(values, :desc)
      end

      floats = [1.0, :nan, :infinity, -1.0, :neg_infinity, nil]

      assert floats |> Array.from_list!() |> Array.sort!() |> Array.to_list!() == [
               :neg_infinity,
               -1.0,
               1.0,
               :infinity,
               :nan,
               nil
             ]
    end

    test "of many rows agrees with Elixir, also with ties and nulls" do
      :rand.seed(:exsss, {4, 5, 6})
      count = 70_000

      columns = [
        wide: for(_ <- 1..count, do: :rand.uniform(1_000_000_000) - 500_000_000),
        few: for(_ <- 1..count, do: if(:rand.uniform(9) > 1, do: :rand.uniform(300))),
        # Most rows have the same value.
        same: for(_ <- 1..count, do: max(:rand.uniform(100) - 90, 0)),
        name: for(_ <- 1..count, do: "name-#{:rand.uniform(200)}"),
        i: Enum.to_list(1..count)
      ]

      table = Array.from_columns!(columns)
      rows = columns |> Keyword.values() |> Enum.zip()

      for {keys, by} <- [
            {:wide, &elem(&1, 0)},
            {[desc: :wide], &(-elem(&1, 0))},
            {[:few, :wide], &{is_nil(elem(&1, 1)), elem(&1, 1), elem(&1, 0)}},
            {[desc: :same, asc: :few], &{-elem(&1, 2), is_nil(elem(&1, 1)), elem(&1, 1)}},
            {[:same, :name, :few], &{elem(&1, 2), elem(&1, 3), is_nil(elem(&1, 1)), elem(&1, 1)}},
            {[:name, :same], &{elem(&1, 3), elem(&1, 2)}}
          ] do
        sorted = table |> Array.sort!(keys) |> Array.child!("i") |> Array.to_list!()
        assert sorted == rows |> Enum.sort_by(by) |> Enum.map(&elem(&1, 4)), inspect(keys)
      end
    end

    test "of many different texts, UUIDs and wide decimals agrees with Elixir" do
      :rand.seed(:exsss, {4, 5, 6})
      count = 70_000
      number = fn -> :rand.uniform(1_000_000_000) end
      long = "https://example.com/" <> String.duplicate("a", 50)

      text = fn
        1 -> nil
        2 -> ""
        3 -> "zebra"
        n when n < 40 -> "user-"
        n when n < 60 -> "#{long}/#{rem(number.(), 5)}"
        _ -> "user-#{number.()}"
      end

      texts = for _ <- 1..count, do: text.(:rand.uniform(100))
      decimals = for _ <- 1..count, do: Decimal.new(1, number.() * 10 ** 15, -2)
      signed = for d <- decimals, do: if(:rand.uniform(2) == 1, do: Decimal.negate(d), else: d)

      uuids =
        for _ <- 1..count do
          <<a::binary-4, b::binary-4, c::binary-4, d::binary-12>> =
            Base.encode16(:rand.bytes(12), case: :lower)

          "0192abcd-#{a}-#{b}-#{c}-#{d}"
        end

      table =
        Array.from_columns!(
          text: texts,
          decimal: Array.from_list!(signed, dtype: {:decimal, 30, 2}),
          uuid: Array.from_list!(uuids, dtype: :uuid),
          i: Enum.to_list(1..count)
        )

      order = fn keys -> table |> Array.sort!(keys) |> Array.child!("i") |> Array.to_list!() end
      sorted = fn values, by -> values |> Enum.with_index(1) |> Enum.sort_by(by) end
      places = fn pairs -> Enum.map(pairs, &elem(&1, 1)) end

      ascending = sorted.(texts, fn {text, _} -> {is_nil(text), text} end)
      assert order.(:text) == places.(ascending)

      # The text itself moves too, also that of rows which are most of a larger table.
      by_number = Array.sort!(table, desc: :i)
      assert Array.to_list!(Array.child!(by_number, "text")) == Enum.reverse(texts)
      taken = Array.take!(table, Enum.map(0..(count - 1), &rem(&1, 50)))
      taken = Array.child!(Array.sort!(taken, desc: :i), "text")
      assert Array.to_list!(taken) == for(n <- 49..0//-1, _ <- 1..1_400, do: Enum.at(texts, n))

      # So many that the text is copied in its new order.
      many = Array.concat!(List.duplicate(Array.take!(table, 0..(count - 1)), 4))
      many = Array.child!(Array.sort!(many, desc: :i), "text")

      assert Array.to_list!(many) ==
               texts |> Enum.reverse() |> Enum.flat_map(&List.duplicate(&1, 4))

      # Descending, but with equal rows in their order and nulls last.
      groups = ascending |> Enum.reject(&is_nil(elem(&1, 0))) |> Enum.chunk_by(&elem(&1, 0))
      nulls = Enum.filter(ascending, &is_nil(elem(&1, 0)))
      descending = Enum.concat(Enum.reverse(groups)) ++ nulls
      assert order.(desc: :text) == places.(descending)

      for limit <- [10, 50_000, 69_900] do
        assert {:ok, first} = Array.sort_within(table, [:text], limit, nil)
        assert Array.to_list!(Array.child!(first, "i")) == places.(Enum.take(ascending, limit))
      end

      assert order.(:decimal) ==
               places.(sorted.(signed, &Decimal.to_integer(Decimal.mult(elem(&1, 0), 100))))

      assert order.(:uuid) == places.(sorted.(uuids, &elem(&1, 0)))
    end

    test "of many rows ends at its deadline" do
      {:ok, array} = Array.from_buffer(:crypto.strong_rand_bytes(16_000_000), :i64)
      keys = [asc: Vortex.Expr.root()]
      assert {:error, %Error{code: :timeout}} = Array.sort_within(array, keys, nil, 1)
      assert {:ok, _} = Array.sort_within(array, keys, nil, 60_000)
    end
  end

  describe "dates and times" do
    setup %{tmp_dir: dir} do
      at = [~U[2026-12-21 23:30:00Z], ~U[2026-12-22 00:10:00Z], nil]

      %{
        events:
          open(
            [id: 1..3, at: at, local: [~N[2026-12-21 08:00:00], ~N[1969-12-31 23:59:59], nil]],
            dir
          )
      }
    end

    test "filters and groups by the day of a timestamp", %{events: file} do
      day = ~D[2026-12-21]

      assert [%{"id" => 1}] =
               file
               |> Vortex.read!(where: Vortex.expr(date(at) == ^day), columns: [:id])
               |> rows()

      assert file
             |> Vortex.group_by!([day: Vortex.expr(date(at))], n: :count)
             |> Array.to_columns!() ==
               %{"day" => [day, ~D[2026-12-22], nil], "n" => [1, 1, 1]}

      assert file
             |> Vortex.select(d: Vortex.expr(date(local)), t: Vortex.expr(time(local)))
             |> Vortex.collect!()
             |> rows()
             |> Enum.map(&{&1["d"], &1["t"] && Time.truncate(&1["t"], :second)}) ==
               [{day, ~T[08:00:00]}, {~D[1969-12-31], ~T[23:59:59]}, {nil, nil}]
    end

    test "changes time zones", %{events: file} do
      paris = "Europe/Paris"
      count = &Vortex.count!(Vortex.filter(file, &1))
      assert count.(Vortex.expr(date(convert_time_zone(at, ^paris)) == ~D[2026-12-22])) == 2
      assert count.(Vortex.expr(time(replace_time_zone(local, "UTC")) == ~T[08:00:00])) == 1

      assert {:error, %Error{code: :type_mismatch}} =
               Vortex.count(Vortex.filter(file, Vortex.expr(date(id) == ^~D[2026-12-22])))

      assert {:error, %Error{}} =
               Vortex.collect(
                 Vortex.select(file, x: Vortex.expr(convert_time_zone(at, "Nowhere/None")))
               )
    end

    test "survive a round trip as text" do
      expression =
        Vortex.expr(
          date(convert_time_zone(at, "Europe/Paris")) == ~D[2026-12-22] and
            time(replace_time_zone(b, nil)) < ~T[10:00:00]
        )

      assert {:ok, ^expression} =
               expression
               |> Vortex.Expr.to_portable()
               |> Jason.encode!()
               |> Jason.decode!()
               |> Vortex.Expr.from_portable()

      assert inspect(expression) =~ ~s{date(convert_time_zone(col("at"), "Europe/Paris"))}
    end
  end

  describe "many groups" do
    # The first rows have few keys, so that the table of groups is in use before all workers share
    # it. Later ones have thousands, short and long, with nulls between them.
    setup %{tmp_dir: dir} do
      :rand.seed(:exsss, {27, 12, 2026})

      rows =
        for row <- 1..60_000 do
          number = if row <= 20_000, do: rem(row, 3), else: :rand.uniform(15_000)
          text = if rem(number, 2) == 0, do: "k#{number}", else: "a longer key, number #{number}"
          text = if row > 1_000 and rem(number, 50) == 0, do: nil, else: text
          %{text: text, part: rem(row, 2) == 0, value: row / 8}
        end

      schema = [text: {:nullable, :utf8}, part: :bool, value: :f64]
      %{source: open(Array.from_rows!(rows, schema: schema), dir), rows: rows}
    end

    test "come in the order in which they appear", %{source: source, rows: rows} do
      for {keys, key} <- [{[:text], &{&1.text}}, {[:text, :part], &{&1.text, &1.part}}] do
        groups = Enum.group_by(rows, key, & &1.value)
        order = rows |> Enum.map(key) |> Enum.uniq()
        assert length(order) > 10_000

        aggregates = [count: :count, first: {:first, :value}, total: {:sum, :value}]

        for table <- [
              Vortex.group_by!(source, keys, aggregates),
              source |> Vortex.read!() |> Array.group_by!(keys, aggregates)
            ] do
          columns = Array.to_columns!(table)
          found = Enum.zip(Enum.map(keys, &columns[to_string(&1)]))
          assert found == order
          assert columns["count"] == Enum.map(order, &length(groups[&1]))
          assert columns["first"] == Enum.map(order, &hd(groups[&1]))
          assert columns["total"] == Enum.map(order, &Enum.sum(groups[&1]))
        end
      end
    end

    test "are the same with :limit as the first of all", %{source: source} do
      for keys <- [[:text], [:text, :part]],
          order <- [[desc: :count], [desc: :count, asc: :text], [:text], [desc: :total]] do
        aggregates = [count: :count, total: {:sum, :value}]
        all = Vortex.group_by!(source, keys, aggregates, order_by: order)

        for limit <- [0, 1, 10, 9_000, 1_000_000] do
          first = Vortex.group_by!(source, keys, aggregates, order_by: order, limit: limit)
          wanted = all |> Array.to_rows!() |> Enum.take(limit)
          assert Array.to_rows!(first) == wanted
        end
      end
    end

    test "count toward the limits", %{source: source} do
      for keys <- [[:text], [:text, :part]], limit <- [[max_rows: 5_000], [max_bytes: 200_000]] do
        assert {:error, %Error{code: :resource_limit}} = Vortex.group_by(source, keys, [], limit)
      end
    end
  end
end
