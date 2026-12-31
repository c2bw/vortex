defmodule Vortex.GroupBatchesTest do
  # Groups are found in batches that several threads read, and must not depend on that.
  use ExUnit.Case, async: true

  alias Vortex.{Array, Expr}

  @rows 70_000
  @min_i64 -0x8000000000000000
  @max_u64 0xFFFFFFFFFFFFFFFF

  setup_all do
    pick = fn i, list -> Enum.at(list, rem(i * 7_919 + div(i, 9_000), length(list))) end

    rows =
      for i <- 0..(@rows - 1) do
        %{
          time: i * 5,
          sorted: div(i, 3_000),
          late: if(i > 60_000, do: 100_000 - i, else: rem(i, 3)),
          small: pick.(i, [3, -4, nil, 0, 7]),
          sparse: pick.(i, [@min_i64, 0x7FFFFFFFFFFFFFFF, 12, nil, -1]),
          wide: pick.(i, [0, @max_u64, @max_u64 - 1]),
          bool: pick.(i, [true, nil, false]),
          float: pick.(i, [:nan, 0.0, -0.0, 1.5, nil, :infinity]),
          text: pick.(i, ["a", "", nil, "a text that is not stored inline", "é"]),
          many: "customer #{rem(i * 7_919, 40_000)}",
          id: rem(i * 7_919, 40_000) * 1_000_003,
          value: rem(i, 1_000) / 8,
          count: rem(i, 100) - 50
        }
      end

    schema = [
      time: :i64,
      sorted: :i32,
      late: :i64,
      small: {:nullable, :i8},
      sparse: {:nullable, :i64},
      wide: :u64,
      bool: {:nullable, :bool},
      float: {:nullable, :f64},
      text: {:nullable, :utf8},
      many: :utf8,
      id: :i64,
      value: :f64,
      count: :i64
    ]

    table = Array.from_rows!(rows, schema: schema)
    # Many small blocks, so that threads finish them out of order.
    %{
      rows: rows,
      source:
        Vortex.open!({:binary, Array.to_binary!(table, chunk_rows: 2_000, chunk_bytes: 16_000)})
    }
  end

  @aggregates [
    n: :count,
    total: {:sum, :count},
    sum: {:sum, :value},
    least: {:min, :count},
    first: {:first, :time}
  ]

  # The keys in the order in which they first appear, with their aggregates.
  defp expected(rows, keys) do
    rows
    |> Enum.with_index()
    |> Enum.group_by(fn {row, _} -> Enum.map(keys, &same(row[&1])) end)
    |> Enum.sort_by(fn {_, [{_, first} | _]} -> first end)
    |> Enum.map(fn {key, rows} ->
      rows = Enum.map(rows, &elem(&1, 0))
      counts = Enum.map(rows, & &1.count)
      sum = rows |> Enum.map(& &1.value) |> Enum.sum()
      key ++ [length(rows), Enum.sum(counts), sum, Enum.min(counts), hd(rows).time]
    end)
  end

  defp same(value) when value == 0.0, do: 0
  defp same(value), do: value

  defp found(source, keys, aggregates \\ @aggregates) do
    group_by = if is_struct(source, Array), do: &Array.group_by!/4, else: &Vortex.group_by!/4
    result = group_by.(source, keys, aggregates, max_bytes: 0xFFFFFFFF)
    columns = Array.to_columns!(result)
    names = Enum.map(keys, &to_string/1) ++ Enum.map(aggregates, &to_string(elem(&1, 0)))
    names |> Enum.map(&Enum.map(columns[&1], fn value -> same(value) end)) |> Enum.zip_with(& &1)
  end

  for keys <- [
        [:sorted],
        [:late],
        [:small],
        [:sparse],
        [:wide],
        [:bool],
        [:float],
        [:text],
        [:id],
        [:many],
        [:sorted, :text],
        [:late, :small],
        [:small, :sparse, :bool],
        [:float, :wide, :text],
        [:sorted, :small, :text, :bool, :sparse],
        [:many, :small]
      ] do
    test "groups by #{Enum.join(keys, ", ")}", %{rows: rows, source: source} do
      assert found(source, unquote(keys)) == Enum.map(expected(rows, unquote(keys)), &zeros/1)
    end
  end

  defp zeros(row), do: Enum.map(row, &same/1)

  test "one integer key keeps the order in which its groups appear" do
    # Several large blocks, which threads read at the same time.
    keys = Enum.map(1..400_000, &div(&1, 10_000))
    table = Array.from_columns!(k: keys, v: Enum.to_list(1..400_000))
    file = Vortex.open!({:binary, Array.to_binary!(table)})

    for _ <- 1..20 do
      result = Vortex.group_by!(file, :k, n: :count, least: {:min, :v}) |> Array.to_columns!()
      assert result["k"] == Enum.to_list(0..40)
      assert result["least"] == Enum.sort(result["least"])
    end
  end

  test "a sum of integers that does not fit, and one that does in the end" do
    big = 0x7FFFFFFFFFFFFFFF
    file = fn values -> Vortex.open!({:binary, Array.to_binary!(Array.from_columns!(values))}) end
    keys = Enum.map(1..20_000, &rem(&1, 2))

    fits = Enum.map(1..20_000, fn i -> if i in [1, 3], do: big, else: 0 end)
    fits = List.replace_at(fits, 19_998, -big)
    source = file.(k: keys, t: Enum.map(keys, &"key #{&1}"), v: fits)

    for key <- [[:k], [:t], [:k, :t]] do
      assert [[_ | _] = one, _] = found(source, key, total: {:sum, :v})
      assert List.last(one) == big
    end

    source = file.(k: keys, t: Enum.map(keys, &"key #{&1}"), v: List.duplicate(big, 20_000))
    results = for k <- [[:k], [:t], [:k, :t]], do: Vortex.group_by(source, k, total: {:sum, :v})
    assert [result] = results |> Enum.map(&summary/1) |> Enum.uniq()
    assert result
  end

  defp summary({:error, error}), do: error.code
  defp summary({:ok, table}), do: Array.to_columns!(table)["total"]

  test "computed keys and filtered rows", %{rows: rows, source: source} do
    bucket = Expr.divide(Expr.col("time"), 50_000)
    query = Vortex.filter(source, Expr.eq(Expr.col("bool"), true))
    rows = for row <- rows, row.bool, do: Map.put(row, :bucket, div(row.time, 50_000))

    result =
      query |> Vortex.group_by!([{"bucket", bucket}, :text], n: :count) |> Array.to_columns!()

    wanted = expected(rows, [:bucket, :text])

    assert Enum.zip([result["bucket"], result["text"], result["n"]]) ==
             Enum.map(wanted, fn [bucket, text, n | _] -> {bucket, text, n} end)
  end

  describe "distinct values" do
    @describetag :tmp_dir

    # Enough pairs of a group and a value for several threads, and some that repeat or are null.
    setup %{tmp_dir: dir} do
      rows =
        for i <- 0..49_999 do
          number = rem(i * 7_919, 30_000)
          some = if rem(i, 11) != 0, do: number

          %{
            few: if(rem(i, 13) != 0, do: rem(div(i, 3), 5)),
            many: rem(i * 31, 20_000),
            late: if(i < 25_000, do: rem(i, 4), else: div(i, 2)),
            int: some,
            unsigned: number,
            bool: some && rem(some, 2) == 0,
            float: Enum.at([:nan, -0.0, 0.0, nil, number / 4], rem(i, 5)),
            text: some && "text number #{number}",
            decimal: some && Decimal.new(1, number, -2),
            uuid: <<rem(i, 9_000)::128>>,
            on: rem(i, 3) == 0
          }
        end

      schema = [
        few: {:nullable, :i8},
        many: :i64,
        late: :i64,
        int: {:nullable, :i32},
        unsigned: :u64,
        bool: {:nullable, :bool},
        float: {:nullable, :f64},
        text: {:nullable, :utf8},
        decimal: {:nullable, {:decimal, 20, 2}},
        uuid: :uuid,
        on: :bool
      ]

      for {part, number} <- Enum.with_index(Enum.chunk_every(rows, 23_000)) do
        table = Array.from_rows!(part, schema: schema)
        Vortex.write!(Path.join(dir, "#{number}.vortex"), table, durability: :none)
      end

      table = Array.from_rows!(rows, schema: schema)
      file = Vortex.open!({:binary, Array.to_binary!(table, chunk_rows: 9_000)})
      %{rows: rows, sources: [file, Vortex.Dataset.open!(dir), table]}
    end

    @values [:int, :unsigned, :bool, :float, :text, :decimal, :uuid]

    test "of every type are counted for each group", %{rows: rows, sources: sources} do
      where = [where: Expr.col("on")]

      aggregates =
        Enum.map(@values, &{&1, {:count_distinct, &1}}) ++
          Enum.map(@values, &{"#{&1}_on", {:count_distinct, &1, where}})

      for keys <- [[:few], [:many], [:late, :few]] do
        wanted =
          rows
          |> Enum.with_index()
          |> Enum.group_by(fn {row, _} -> Enum.map(keys, &row[&1]) end)
          |> Enum.sort_by(fn {_, [{_, first} | _]} -> first end)
          |> Enum.map(fn {key, rows} ->
            rows = Enum.map(rows, &elem(&1, 0))
            on = Enum.filter(rows, & &1.on)
            key ++ Enum.map(@values, &distinct(rows, &1)) ++ Enum.map(@values, &distinct(on, &1))
          end)

        for source <- sources, do: assert(found(source, keys, aggregates) == wanted)
      end
    end

    test "count toward the limit beside others", %{sources: [file, dataset | _]} do
      for source <- [file, dataset], value <- [:int, :text] do
        aggregates = [d: {:count_distinct, value}, m: {:max, :text}]
        run = &Vortex.group_by(source, :few, aggregates, max_bytes: &1)
        # About 30,000 pairs of 28 bytes, or more for text.
        assert {:error, %{code: :resource_limit}} = run.(500_000)
        assert {:ok, _} = run.(20_000_000)
      end
    end
  end

  describe "many groups of several files" do
    @describetag :tmp_dir

    # Files with more keys than one thread merges. Half of them were in the file before, and the
    # last file is small.
    setup %{tmp_dir: dir} do
      rows =
        for {file, count} <- [{0, 24_000}, {1, 24_000}, {2, 24_000}, {3, 50}], i <- 1..count do
          key = file * 12_000 + rem(i * 7_919, 24_000)
          some = if key != 13_000, do: key

          %{
            file: file,
            dense: some,
            sparse: some && some * 1_000_003 - 9_000_000_000,
            float: some && some / 8,
            text: some && "key number #{some}",
            half: div(key, 2),
            odd: if(rem(key, 2) == 1, do: "odd"),
            time: file * 100_000 + i,
            count: rem(i, 7),
            value: i / 8
          }
        end

      schema = [
        dense: {:nullable, :i32},
        sparse: {:nullable, :i64},
        float: {:nullable, :f64},
        text: {:nullable, :utf8},
        half: :i64,
        odd: {:nullable, :utf8},
        time: :i64,
        count: :i64,
        value: :f64
      ]

      for {file, part} <- Enum.group_by(rows, & &1.file) do
        table = Array.from_rows!(Enum.map(part, &Map.delete(&1, :file)), schema: schema)
        Vortex.write!(Path.join(dir, "#{file}.vortex"), table, durability: :none)
      end

      %{rows: rows, dataset: Vortex.Dataset.open!(dir)}
    end

    for keys <- [[:dense], [:sparse], [:float], [:text], [:half, :odd], [:odd, :text]] do
      test "by #{Enum.join(keys, ", ")}", %{rows: rows, dataset: dataset} do
        assert found(dataset, unquote(keys)) == Enum.map(expected(rows, unquote(keys)), &zeros/1)
      end
    end

    test "count toward the limits", %{rows: rows, dataset: dataset} do
      for keys <- [[:sparse], [:text], [:half, :odd]] do
        groups = length(expected(rows, keys))
        run = &Vortex.group_by(dataset, keys, [n: :count], &1)
        assert {:ok, table} = run.(max_rows: groups)
        assert Array.length(table) == groups
        assert {:error, %{code: :resource_limit}} = run.(max_rows: groups - 1)
        # Any one file fits, but not all of them. Null takes no key.
        bytes = 36 * (groups - 1) + 8
        assert {:error, %{code: :resource_limit}} = run.(max_bytes: bytes - 1)
        if keys == [:sparse], do: assert({:ok, _} = run.(max_bytes: bytes))
      end
    end
  end

  defp distinct(rows, key) do
    rows |> Enum.map(&same(&1[key])) |> Enum.reject(&is_nil/1) |> Enum.uniq() |> length()
  end
end
