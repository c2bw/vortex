defmodule Vortex.ShapingTest do
  use ExUnit.Case, async: true

  import Vortex, only: [expr: 1]
  alias Vortex.{Array, Dataset, Error}

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    :rand.seed(:exsss, {7, 8, 9})

    rows =
      for id <- 1..5_000 do
        %{
          id: id,
          region: Enum.random(["eu", "us", nil]),
          amount: Enum.random([nil | Enum.to_list(1..300)]),
          name: String.duplicate("n", :rand.uniform(12)) <> "#{:rand.uniform(400)}",
          price: :rand.uniform(100) / 4
        }
      end

    path = Path.join(dir, "one.vortex")
    Vortex.write!(path, rows)
    file = Vortex.open!(path)
    on_exit(fn -> Vortex.close(file) end)

    File.mkdir_p!(Path.join(dir, "many"))

    for {part, index} <- Enum.with_index(Enum.chunk_every(rows, 700)),
        do: Vortex.write!(Path.join(dir, "many/#{index}.vortex"), part)

    %{rows: rows, source: file, path: path}
  end

  defp many(dir), do: Dataset.open!(Path.join(dir, "many"))

  # Nulls last in both directions, and equal rows in their order.
  defp sorted(rows, keys) do
    Enum.reduce(Enum.reverse(keys), rows, fn {direction, key}, rows ->
      {present, missing} = Enum.split_with(rows, &(&1[key] != nil))
      Enum.sort_by(present, & &1[key], direction) ++ missing
    end)
  end

  describe "top" do
    test "agrees with sorting everything", %{rows: rows, source: file, tmp_dir: dir} do
      for source <- [file, many(dir)],
          keys <- [
            [desc: :amount],
            [asc: :region, desc: :name],
            [asc: :name],
            [desc: :region, asc: :amount, desc: :id]
          ],
          count <- [1, 10, 900, 6_000] do
        expected = rows |> sorted(keys) |> Enum.take(count) |> Enum.map(& &1.id)
        assert %{"id" => ^expected} = source |> Vortex.top!(count, keys) |> Array.to_columns!()
      end
    end

    # A large file is read twice: first the keys, and then the rows that were found.
    test "finds the first rows of a large file", %{tmp_dir: dir} do
      dir = Path.join(dir, "large")
      File.mkdir_p!(dir)

      rows =
        for id <- 1..40_000 do
          key = if rem(id, 50) > 0, do: :rand.uniform(500)
          %{id: id, key: key, text: "text #{id}", nested: %{half: id / 2, list: [id]}}
        end

      nested = {:struct, [half: :f64, list: {:list, :i64}]}
      schema = [id: :i64, key: {:nullable, :i64}, text: :utf8, nested: nested]
      table = Array.from_rows!(rows, schema: schema)
      path = Path.join(dir, "1.vortex")
      Vortex.write!(path, table)
      Vortex.write!(Path.join(dir, "2.vortex"), Array.slice!(table, 0, 100))
      file = Vortex.open!(path)
      on_exit(fn -> Vortex.close(file) end)

      # Equal keys keep the order of the rows, and nulls come last.
      order = fn rows, sign -> Enum.sort_by(rows, &{is_nil(&1.key), sign * (&1.key || 0)}) end

      sources = [
        {file, rows},
        {Vortex.filter(file, expr(id > 39_500)), Enum.drop(rows, 39_500)},
        {Vortex.filter(file, expr(id > 40_000)), []},
        {Dataset.open!(dir), rows ++ Enum.take(rows, 100)}
      ]

      for {source, rows} <- sources, {keys, sign} <- [{:key, 1}, {[desc: :key], -1}] do
        sorted = order.(rows, sign)

        for count <- [1, 10, 600] do
          found = source |> Vortex.top!(count, keys) |> Array.to_rows!()

          expected =
            for %{id: id, key: key} <- Enum.take(sorted, count) do
              nested = %{"half" => id / 2, "list" => [id]}
              %{"id" => id, "key" => key, "text" => "text #{id}", "nested" => nested}
            end

          assert found == expected
        end
      end

      renamed = file |> Vortex.select(name: expr(text), at: expr(id)) |> Vortex.top!(2, desc: :at)
      expected = %{"name" => ["text 40000", "text 39999"], "at" => [40_000, 39_999]}
      assert Array.to_columns!(renamed) == expected

      assert {:error, %Error{code: :resource_limit}} =
               Vortex.top(file, 600, :key, max_bytes: 15_000)
    end

    test "filters, computes and orders by columns it does not return", %{rows: rows, source: file} do
      expected =
        rows
        |> Enum.filter(&(&1.region == "eu"))
        |> sorted(desc: :price, asc: :id)
        |> Enum.take(5)

      top =
        file
        |> Vortex.filter(expr(region == "eu"))
        |> Vortex.select([:id, twice: expr(price * 2)])
        |> Vortex.top!(5, desc: :price, asc: :id)

      assert Array.to_rows!(top) ==
               Enum.map(expected, &%{"id" => &1.id, "twice" => &1.price * 2})

      assert 0 == file |> Vortex.filter(expr(id < 0)) |> Vortex.top!(5, :id) |> Array.length()
      assert_raise ArgumentError, fn -> file |> Vortex.limit(5) |> Vortex.top(5, :id) end
      assert {:error, %Error{code: :invalid_expression}} = Vortex.top(file, 5, :nope)

      assert {:error, %Error{code: :resource_limit} = error} =
               Vortex.top(file, 4_000, :id, max_bytes: 100)

      assert error.message =~ "max_bytes: 100"
    end
  end

  describe "columns" do
    test "with_columns and rename apply step by step", %{rows: rows, source: file, tmp_dir: dir} do
      for source <- [file, many(dir)] do
        query =
          source
          |> Vortex.rename(name: :label)
          |> Vortex.with_columns(double: expr(price * 2), price: expr(price + 1))
          |> Vortex.with_columns(big: expr(double > 40 and starts_with(label, "nn")))
          |> Vortex.filter(expr(big and price > 22))
          |> Vortex.limit(5)

        expected =
          rows
          |> Enum.filter(
            &(&1.price * 2 > 40 and String.starts_with?(&1.name, "nn") and &1.price + 1 > 22)
          )
          |> Enum.take(5)
          |> Enum.map(
            &%{
              "id" => &1.id,
              "region" => &1.region,
              "amount" => &1.amount,
              "label" => &1.name,
              "price" => &1.price + 1,
              "double" => &1.price * 2,
              "big" => true
            }
          )

        assert query |> Vortex.collect!() |> Array.to_rows!() == expected
        assert Vortex.sum!(Vortex.with_columns(source, d: expr(id * 2)), :d) == 5_000 * 5_001

        assert Vortex.sum!(Vortex.with_columns(source, d: expr(id * 2)), expr(d - id)) ==
                 2_500 * 5_001
      end

      narrowed = file |> Vortex.select([:id, :price]) |> Vortex.select([:price])

      assert Array.dtype(Vortex.collect!(Vortex.limit(narrowed, 1))) ==
               {:struct, [{"price", :f64}]}

      assert_raise ArgumentError, ~r/not among/, fn -> Vortex.select(narrowed, [:id]) end
      assert_raise ArgumentError, ~r/no column "nope"/, fn -> Vortex.rename(file, nope: :x) end
      assert_raise ArgumentError, ~r/same name/, fn -> Vortex.rename(file, id: :name) end
    end

    test "arrays do the same in memory" do
      table = Array.from_columns!(a: [1, 2], b: ["x", "y"])

      assert table |> Array.with_columns!(a: expr(a * 10), c: 5..6) |> Array.to_columns!() ==
               %{"a" => [10, 20], "b" => ["x", "y"], "c" => [5, 6]}

      assert table |> Array.with_columns!(a: [7, 8]) |> Array.dtype() ==
               {:struct, [{"a", :i64}, {"b", :utf8}]}

      assert table |> Array.with_columns!(a: [7, 8], b: [1, 2]) |> Array.to_columns!() ==
               %{"a" => [7, 8], "b" => [1, 2]}

      assert {:error, %Error{code: :schema_mismatch}} = Array.with_columns(table, c: [1])
      assert {:error, %Error{code: :invalid_expression}} = Array.rename(table, z: :y)
    end
  end

  describe "a wide table" do
    @tag timeout: 180_000
    test "is written, read and queried", %{tmp_dir: dir} do
      files = Path.join(dir, "files")
      File.mkdir_p!(files)
      path = Path.join(files, "wide.vortex")
      # More than 1,024 failed once. A debug build takes seconds to write so many, and far longer
      # next to other tests on a machine with few cores.
      slow = [timeout: 120_000]
      columns = for i <- 1..1_200, do: {"c#{i}", [i, nil]}
      assert :ok = Vortex.write(path, columns, slow)
      assert path |> Vortex.read!(slow) |> Array.to_columns!() == Map.new(columns)

      Vortex.with_file!(path, fn file ->
        renamed = file |> Vortex.rename(c1: :first) |> Vortex.collect!(slow)
        assert [%{"first" => 1, "c1200" => 1_200}, %{"first" => nil}] = Array.to_rows!(renamed)
      end)

      # Files that lack columns or hold no nulls need a value or a cast for each of them.
      other = for i <- 800..1_600, do: {"c#{i}", [i]}
      Vortex.write!(Path.join(files, "x.vortex"), other, slow)
      both = Dataset.open!(files, missing: nil)
      assert length(Vortex.columns(both)) == 1_600

      assert [%{"c1" => 1, "c1600" => nil}, _, %{"c1" => nil, "c800" => 800, "c1600" => 1_600}] =
               both |> Vortex.read!(slow) |> Array.to_rows!()

      parts = Path.join(dir, "parts")
      assert :ok = Vortex.write(parts, columns, [partition_by: :c1] ++ slow)
      assert Vortex.count!(Dataset.open!(parts)) == 2
    end

    test "has a limit that the error names", %{tmp_dir: dir} do
      columns = for i <- 1..10_001, do: {"c#{i}", [i]}

      assert {:error, %Error{code: :resource_limit, message: message}} =
               Vortex.write(Path.join(dir, "too_wide.vortex"), columns)

      assert message =~ "10,000 columns"
    end
  end

  describe "rows" do
    test "with atom keys, also inside structs and lists" do
      row = %{id: 1, at: ~D[2026-01-01], m: %{k: 1}, l: [%{q: "x"}], o: nil}

      schema = [
        id: :i64,
        at: {:date, :days},
        m: {:struct, [k: :i64]},
        l: {:list, {:struct, [q: :utf8]}},
        o: {:nullable, {:struct, [z: :i64]}}
      ]

      table = Array.from_rows!([row], schema: schema)
      assert Array.to_rows!(table, keys: :atoms) == [row]
      assert Array.to_rows!(table, keys: :atoms!, structs: false) == [%{row | at: 20_454}]

      # The same name at two depths, other alphabets, and types read value by value or as structs.
      row = %{
        日本: 1,
        é: %{日本: ~U[2026-01-01 00:00:00.000000Z], d: Decimal.new("1.50")},
        f: [%{é: nil}]
      }

      extra = [f: {:list, {:struct, [é: {:nullable, :i64}]}}]

      inner = [日本: {:timestamp, :us, "UTC"}, d: {:decimal, 5, 2}]
      nested = Array.from_rows!([row], schema: [日本: :i64, é: {:struct, inner}] ++ extra)
      assert Array.to_rows!(nested, keys: :atoms) == [row]
      assert Array.to_rows!(nested, keys: :atoms!) == [row]
      assert Array.to_rows!(nested) == Array.to_list!(nested)

      assert {:error, %{code: :resource_limit}} =
               Array.to_rows(nested, keys: :atoms, max_bytes: 8)

      odd = Array.from_columns!([{"no such atom #{System.unique_integer()}", [1]}])
      assert_raise ArgumentError, fn -> Array.to_rows(odd, keys: :atoms!) end
      assert_raise ArgumentError, ~r/:keys/, fn -> Array.to_rows(table, keys: :other) end
    end

    test "stream from files and datasets", %{rows: rows, source: file, tmp_dir: dir} do
      for source <- [file, many(dir)] do
        assert source |> Vortex.stream_rows!(keys: :atoms, batch_size: 300) |> Enum.to_list() ==
                 rows

        assert [%{"id" => 1}] =
                 source |> Vortex.select([:id]) |> Vortex.stream_rows!() |> Enum.take(1)
      end
    end

    test "a stream of rows is written in batches", %{tmp_dir: dir} do
      path = Path.join(dir, "stream.vortex")

      rows =
        Stream.map(
          1..25_000,
          &%{id: &1, note: if(&1 > 24_000, do: nil, else: "n"), tags: [%{a: &1}]}
        )

      assert :ok = Vortex.write(path, rows)
      table = Vortex.read!(path)
      assert Array.to_rows!(table, keys: :atoms) == Enum.to_list(rows)
      assert {:struct, [{"id", {:nullable, :i64}} | _]} = Array.dtype(table)

      mixed = Stream.map(1..20_000, &%{id: if(&1 > 15_000, do: "text", else: &1)})

      assert {:error, %Error{code: :schema_mismatch, message: message}} =
               Vortex.write(path, mixed, overwrite: true)

      assert message =~ "pass :schema"
      assert Array.length(Vortex.read!(path)) == 25_000

      assert :ok =
               Vortex.write(path, Stream.map(1..3, &%{id: &1}),
                 schema: [id: :u8],
                 overwrite: true
               )

      assert Vortex.with_file!(path, &Vortex.schema/1) == [{"id", :u8}]

      assert :ok =
               Vortex.write(Path.join(dir, "parts"), Stream.map(1..30, &%{p: rem(&1, 3), v: &1}),
                 schema: [p: :i64, v: :i64],
                 partition_by: :p
               )

      assert Vortex.count!(Dataset.open!(Path.join(dir, "parts"))) == 30

      assert {:error, %Error{message: message}} =
               Vortex.Writer.write_stream(path, [%{id: 1}], overwrite: true)

      assert message =~ "Vortex.write/3"

      assert {:error, %Error{message: message}} =
               Vortex.Writer.write_stream(path, [], overwrite: true)

      assert message =~ "pass :schema"
    end

    test "a stream of rows gives the same table as a list of them", %{tmp_dir: dir} do
      path = Path.join(dir, "rows.vortex")

      write = fn rows, opts ->
        with :ok <- Vortex.write(path, rows, [overwrite: true] ++ opts),
             do: path |> Vortex.read!() |> Array.to_rows!(keys: :atoms)
      end

      # A stream is written 10,000 rows at a time, so the rows after these start a new batch.
      full = for id <- 1..10_000, do: %{id: id, tags: [id]}

      for rows <- [
            [%{id: 1}, %{}],
            [%{}, %{id: 1}],
            [%{id: 1}, %{}, %{}, %{id: 2}],
            [%{}, %{tags: [7, 8]}],
            full ++ [%{}],
            full ++ [%{}, %{id: 5}],
            full ++ [%{tags: [7, 8]}],
            full ++ [%{tags: []}],
            tl(full) ++ [%{}, %{tags: []}, %{id: 5}]
          ],
          schema <- [nil, [id: {:nullable, :i64}, tags: {:nullable, {:list, :i64}}]] do
        opts = [missing: nil, schema: schema]
        expected = write.(rows, opts)
        assert length(expected) == length(rows)
        assert write.(Stream.map(rows, & &1), opts) == expected
      end

      assert write.(Stream.map([%{id: 1}, %{}], & &1), missing: nil) == [%{id: 1}, %{id: nil}]

      # Without `missing: nil`, both refuse such rows.
      for rows <- [[%{id: 1}, %{}], [%{}, %{id: 1}], full ++ [%{}]],
          data <- [rows, Stream.map(rows, & &1)] do
        assert {:error, %Error{code: :schema_mismatch, operation: :from_rows}} = write.(data, [])
      end

      for rows <- [[%{id: 1}], full] do
        mixed = Stream.concat(rows, [Array.from_columns!(id: [1])])
        assert_raise ArgumentError, ~r/not both/, fn -> write.(mixed, []) end
      end

      batches = Stream.map([%{id: [1, 2]}, %{id: []}, [%{id: 3}]], & &1)
      assert write.(batches, []) == [%{id: 1}, %{id: 2}, %{id: 3}]
    end
  end

  describe "aggregates" do
    test "distinct, quantiles, spread and conditions", %{rows: rows, source: file, tmp_dir: dir} do
      aggregates = [
        names: {:count_distinct, :name},
        amounts: {:count_distinct, :amount},
        median: {:median, :amount},
        p90: {:quantile, :price, 0.9},
        sd: {:stddev, :amount},
        var: {:variance, :price},
        dear: {:count, where: expr(price > 20)},
        sum: {:sum, :amount, where: expr(price > 20)},
        last: {:last, :name, where: expr(amount > 290)},
        nulls: {:null_count, :amount, where: expr(price > 20)},
        distinct: {:count_distinct, :amount, where: expr(price > 20)},
        q: {:quantile, :amount, 0.25, where: expr(price > 20)}
      ]

      expected = fn rows ->
        amounts = for %{amount: a} when a != nil <- rows, do: a
        prices = Enum.map(rows, & &1.price)
        dear = Enum.filter(rows, &(&1.price > 20))
        dear_amounts = for %{amount: a} when a != nil <- dear, do: a
        last = rows |> Enum.filter(&(&1.amount != nil and &1.amount > 290)) |> List.last()

        %{
          names: rows |> Enum.uniq_by(& &1.name) |> length(),
          amounts: amounts |> Enum.uniq() |> length(),
          median: quantile(amounts, 0.5),
          p90: quantile(prices, 0.9),
          sd: :math.sqrt(variance(amounts)),
          var: variance(prices),
          dear: length(dear),
          sum: if(dear_amounts != [], do: Enum.sum(dear_amounts)),
          last: last && last.name,
          nulls: Enum.count(dear, &is_nil(&1.amount)),
          distinct: dear_amounts |> Enum.uniq() |> length(),
          q: quantile(dear_amounts, 0.25)
        }
      end

      for source <- [file, many(dir)] do
        assert close?(Vortex.aggregate!(source, aggregates), expected.(rows))

        groups = source |> Vortex.group_by!(:region, aggregates) |> Array.to_rows!(keys: :atoms)
        assert length(groups) == 3

        for group <- groups do
          same = Enum.filter(rows, &(&1.region == group.region))
          assert close?(Map.delete(group, :region), expected.(same))
        end
      end
    end

    test "few or no values, and limits", %{source: file} do
      table =
        Array.from_columns!([x: [2.0, nil], n: [nil, nil]],
          schema: [x: {:nullable, :f64}, n: {:nullable, :i64}]
        )

      assert Array.aggregate!(table,
               m: {:median, :x},
               s: {:stddev, :x},
               q: {:quantile, :n, 1},
               d: {:count_distinct, :n}
             ) ==
               %{m: 2.0, s: nil, q: nil, d: 0}

      assert {:error, %Error{code: :resource_limit}} =
               Vortex.aggregate(file, [m: {:median, :id}], max_bytes: 1_000)

      assert_raise ArgumentError, ~r/:quantile/, fn ->
        Vortex.aggregate(file, q: {:quantile, :id, 95})
      end

      assert {:error, %Error{}} = Vortex.aggregate(file, q: {:count, where: expr(id + 1)})
      decimals = Array.from_columns!(d: [Decimal.new("1.10"), Decimal.new("2.30")])

      assert Array.aggregate!(decimals, m: {:median, :d}, n: {:count_distinct, :d}) == %{
               m: 1.7,
               n: 2
             }
    end

    test "groups in order, and only the first", %{rows: rows, source: file} do
      expected =
        rows
        |> Enum.group_by(& &1.price)
        |> Enum.map(fn {price, rows} -> %{"price" => price, "n" => length(rows)} end)
        |> Enum.sort_by(&{-&1["n"], &1["price"]})
        |> Enum.take(4)

      options = [order_by: [desc: :n, asc: :price], limit: 4]

      assert file |> Vortex.group_by!(:price, [n: :count], options) |> Array.to_rows!() ==
               expected

      assert file
             |> Vortex.read!()
             |> Array.group_by!(:price, [n: :count], options)
             |> Array.to_rows!() == expected
    end
  end

  defp quantile([], _share), do: nil

  defp quantile(values, share) do
    values = Enum.sort(values)
    position = share * (length(values) - 1)
    low = Enum.at(values, trunc(position))
    high = Enum.at(values, trunc(position) + 1, low)
    low + (high - low) * (position - trunc(position))
  end

  defp variance(values) do
    mean = Enum.sum(values) / length(values)
    Enum.sum(Enum.map(values, &((&1 - mean) ** 2))) / (length(values) - 1)
  end

  defp close?(got, expected) do
    for {key, value} <- expected do
      same = if is_float(value), do: abs(got[key] - value) < 1.0e-6, else: got[key] == value
      assert same, "#{key}: #{inspect(got[key])} instead of #{inspect(value)}"
    end

    map_size(got) == map_size(expected)
  end
end
