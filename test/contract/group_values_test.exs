defmodule Vortex.GroupValuesTest do
  # What aggregates read in a faster way than row by row gives the same as plain Elixir.
  use ExUnit.Case, async: true

  require Vortex
  import Bitwise
  alias Vortex.{Array, Error}

  @moduletag :tmp_dir

  defp open(table, dir, opts \\ []) do
    path = Path.join(dir, "#{System.unique_integer([:positive])}.vortex")
    Vortex.write!(path, table, opts)
    file = Vortex.open!(path)
    on_exit(fn -> Vortex.close(file) end)
    file
  end

  # Two files with the rows of a table, one after the other.
  defp dataset(table, dir) do
    folder = Path.join(dir, "files#{System.unique_integer([:positive])}")
    File.mkdir_p!(folder)
    half = div(table.length, 2)

    for {name, start, count} <- [{"a", 0, half}, {"b", half, table.length - half}],
        do: Vortex.write!("#{folder}/#{name}.vortex", Array.slice!(table, start, count))

    Vortex.Dataset.open!(folder)
  end

  describe "first and last values of groups" do
    setup do
      :rand.seed(:exsss, {31, 12, 2026})
      pick = &Enum.random/1

      rows =
        for row <- 0..23_999 do
          number = :rand.uniform(1_000_000)
          text = pick.([nil, "", "short", "a longer text with the number #{number}"])

          %{
            few: pick.([1, 2, 3, nil]),
            zero: pick.([0.0, -0.0, 1.5]),
            some: :rand.uniform(4_000),
            all: rem(row * 7, 24_000) + 1,
            sorted: div(row, 700),
            text: text,
            number: pick.([nil, number, number]),
            bool: pick.([nil, true, false]),
            never: nil,
            list: pick.([nil, [], [number, nil]]),
            map: pick.([nil, %{"a" => number, "b" => text}]),
            at: row
          }
        end

      schema = [
        few: {:nullable, :i64},
        zero: :f64,
        some: :i64,
        all: :i64,
        sorted: :i64,
        text: {:nullable, :utf8},
        number: {:nullable, :i32},
        bool: {:nullable, :bool},
        never: {:nullable, :utf8},
        list: {:nullable, {:list, {:nullable, :i64}}},
        map: {:nullable, {:struct, [{"a", :i64}, {"b", {:nullable, :utf8}}]}},
        at: :i64
      ]

      %{table: Array.from_rows!(rows, schema: schema), rows: rows}
    end

    test "are those of the rows", %{table: table, rows: rows, tmp_dir: dir} do
      columns = [:text, :number, :bool, :never, :list, :map, :at]
      late = [where: Vortex.expr(at >= 11_000 and bool)]

      aggregates =
        for column <- columns, operation <- [:first, :last], where <- [[], [late]] do
          {"#{operation} #{column} #{where != []}",
           List.to_tuple([operation, to_string(column) | where])}
        end

      sources = [open(table, dir), open(table, dir, chunk_rows: 3_000), dataset(table, dir)]

      # All rows are one group.
      for source <- sources, {name, spec} <- aggregates do
        [operation, column | where] = Tuple.to_list(spec)
        column = String.to_existing_atom(column)

        chosen =
          if where == [],
            do: rows,
            else: Enum.filter(rows, &(&1.at >= 11_000 and &1.bool == true))

        values = for row <- chosen, row[column] != nil, do: row[column]

        assert Vortex.aggregate!(source, [{name, spec}]) == %{
                 name => apply(List, operation, [values])
               }
      end

      for key <- [:few, :zero, :some, :all, :sorted] do
        same = &if(&1 == 0.0, do: 0, else: &1)
        groups = Enum.group_by(rows, &same.(&1[key]))
        order = rows |> Enum.map(&same.(&1[key])) |> Enum.uniq()

        results = Enum.map(sources, &Vortex.group_by!(&1, key, aggregates, max_bytes: 1 <<< 30))
        results = [Array.group_by!(table, key, aggregates, max_bytes: 1 <<< 30) | results]

        for result <- results do
          found = Array.to_columns!(result, max_bytes: 1 <<< 30)
          assert Enum.map(found[to_string(key)], same) == order

          for {name, spec} <- aggregates do
            [operation, column | where] = Tuple.to_list(spec)
            column = String.to_existing_atom(column)

            wanted =
              for value <- order do
                values =
                  for row <- groups[value],
                      where == [] or (row.at >= 11_000 and row.bool == true),
                      row[column] != nil,
                      do: row[column]

                apply(List, operation, [values])
              end

            assert found[name] == wanted, "#{name} by #{key}"
          end
        end
      end
    end

    test "count only the values in use toward :max_bytes", %{tmp_dir: dir} do
      # 10 MB of text, of which the groups need 20 KB.
      texts = for row <- 1..5_000, do: String.duplicate("text #{row} ", 200)
      table = Array.from_columns!(k: Enum.map(1..5_000, &rem(&1, 10)), t: texts)

      for source <- [open(table, dir), dataset(table, dir)] do
        result = Vortex.group_by!(source, :k, [t: {:last, :t}], max_bytes: 50_000)
        assert Array.to_columns!(result)["t"] == Enum.take(texts, -10)

        assert {:error, %Error{code: :resource_limit}} =
                 Vortex.group_by(source, :k, [t: {:last, :t}], max_bytes: 10_000)
      end
    end
  end

  describe "one key with long values among new ones with short values" do
    test "holds only its last value", %{tmp_dir: dir} do
      # 1 MB of long texts, of which one is in use at a time.
      rows =
        for row <- 0..2_499 do
          hot = rem(row, 25) == 0
          text = if hot, do: String.duplicate("#{rem(div(row, 25), 10)}", 10_000), else: "short"

          %{
            k: if(hot, do: -1, else: row),
            t: text,
            l: [text],
            m: %{"t" => text},
            u: rem(row, 300)
          }
        end

      schema = [k: :i64, t: :utf8, l: {:list, :utf8}, m: {:struct, [{"t", :utf8}]}, u: :i64]
      table = Array.from_rows!(rows, schema: schema)

      for source <- [open(table, dir, chunk_rows: 25), dataset(table, dir)],
          column <- [:t, :l, :m] do
        asked = [
          last: {:last, column},
          users: {:count_distinct, :u},
          texts: {:count_distinct, :t}
        ]

        for aggregates <- [Enum.take(asked, 1), Enum.take(asked, 2)] do
          found = Vortex.group_by!(source, :k, aggregates, max_bytes: 625_000)
          columns = Array.to_columns!(found, max_bytes: 1 <<< 30)
          assert columns["last"] |> hd() == rows |> Enum.at(2_475) |> Map.get(column)
          assert length(columns["last"]) == 2_401
        end

        # The distinct long texts are held as well.
        found = Vortex.group_by!(source, :k, asked, max_bytes: 1_250_000)
        columns = Array.to_columns!(found, max_bytes: 1 <<< 30)
        assert hd(columns["last"]) == rows |> Enum.at(2_475) |> Map.get(column)
        assert Enum.take(columns["texts"], 3) == [10, 1, 1]
        # Rows 0, 25, 50 and so on of 300 users.
        assert Enum.take(columns["users"], 3) == [12, 1, 1]
      end
    end
  end

  describe "a condition that all aggregates share" do
    setup %{tmp_dir: dir} do
      rows =
        for id <- 0..19_999 do
          %{id: id, val: if(rem(id, 7) > 0, do: id / 4), text: "text #{rem(id * 7, 1_000)}"}
        end

      schema = [id: :i64, val: {:nullable, :f64}, text: :utf8]
      table = Array.from_rows!(rows, schema: schema)
      %{sources: [open(table, dir), dataset(table, dir)], rows: rows}
    end

    defp aggregates(where) do
      [
        n: {:count, where: where},
        vals: {:count, :val, where: where},
        nulls: {:null_count, :val, where: where},
        sum: {:sum, :id, where: where},
        most: {:max, :text, where: where},
        texts: {:count_distinct, :text, where: where},
        first: {:first, :val, where: where},
        last: {:last, :id, where: where},
        half: {:median, :id, where: where}
      ]
    end

    # The same with a first aggregate of all rows.
    defp each(source, where),
      do: source |> Vortex.aggregate!([{:all, :count} | aggregates(where)]) |> Map.delete(:all)

    test "gives what each of them gives", %{sources: sources, rows: rows} do
      conditions = [
        {Vortex.expr(id >= 19_500), &(&1.id >= 19_500)},
        {Vortex.expr(val > 100.0 and id < 700),
         &(&1.val != nil and &1.val > 100.0 and &1.id < 700)},
        {Vortex.expr(is_null(val)), &(&1.val == nil)},
        {Vortex.expr(id >= 0), fn _ -> true end},
        {Vortex.expr(id < 0), fn _ -> false end}
      ]

      for source <- sources, {where, match} <- conditions do
        found = Vortex.aggregate!(source, aggregates(where))
        kept = Enum.filter(rows, match)
        assert found == each(source, where)
        assert found == Vortex.aggregate!(source, Map.new(aggregates(where)))
        assert found.n == length(kept)
        assert found.sum == if(kept != [], do: kept |> Enum.map(& &1.id) |> Enum.sum())
        assert found.most == kept |> Enum.map(& &1.text) |> Enum.max(fn -> nil end)
        assert found.first == kept |> Enum.map(& &1.val) |> Enum.find(& &1)

        # A query with a filter, columns and a range of its own.
        query =
          source
          |> Vortex.select([:text, id: Vortex.expr(id + 1), val: Vortex.expr(val * 2)])
          |> Vortex.filter(Vortex.expr(val > 1_000))

        assert Vortex.aggregate!(query, aggregates(where)) == each(query, where)
      end

      file = hd(sources)
      where = Vortex.expr(rem(id, 2) == 1)

      for query <- [
            Vortex.row_range(file, 100, 5_000),
            Vortex.limit(file, 10),
            Vortex.limit(file, 0)
          ],
          do: assert(Vortex.aggregate!(query, aggregates(where)) == each(query, where))

      assert %{n: 5} = Vortex.aggregate!(Vortex.limit(file, 10), aggregates(where))
    end

    test "gives the same errors", %{sources: sources} do
      for source <- sources do
        for where <- [Vortex.expr(id + 1), Vortex.expr(missing > 1), Vortex.expr(id == "text")] do
          same = Vortex.aggregate(source, a: {:sum, :id, where: where}, b: {:count, where: where})
          assert {:error, %Error{} = error} = same

          assert {:error, other} =
                   Vortex.aggregate(source, a: {:sum, :id, where: where}, b: :count)

          assert Map.take(error, [:code, :operation, :details, :source]) ==
                   Map.take(other, [:code, :operation, :details, :source])
        end

        assert {:error, %Error{code: :type_mismatch, details: %{field: "a"}}} =
                 Vortex.aggregate(source, a: {:sum, :id, where: Vortex.expr(id + 1)})

        assert {:error, %Error{details: %{field: "b"}}} =
                 Vortex.aggregate(source,
                   a: {:count, where: Vortex.expr(id > 1)},
                   b: {:sum, :text, where: Vortex.expr(id > 1)}
                 )
      end
    end
  end

  describe "text with dictionaries" do
    test "gives the same extremes and distinct counts", %{tmp_dir: dir} do
      :rand.seed(:exsss, {1, 2, 3})

      rows =
        for id <- 0..8_999 do
          # The extremes of `text` are in rows without `on`, or few of the others.
          text = Enum.random([nil, "", "b", "kind #{div(id, 3_000)}", "a longer text, kind é"])
          text = if id in [5, 6_011], do: "zzz #{id}", else: text

          %{
            id: id,
            on: Enum.random([true, false, nil]) && id not in [5, 6_011],
            text: text,
            bytes: text && text <> <<255>>,
            mixed: if(id < 3_000, do: text, else: "unique text with the number #{id}"),
            never: nil,
            val: id / 8
          }
        end

      text = {:nullable, :utf8}

      schema = [
        id: :i64,
        on: {:nullable, :bool},
        text: text,
        bytes: {:nullable, :binary},
        mixed: text,
        never: text,
        val: :f64
      ]

      table = Array.from_rows!(rows, schema: schema)
      file = open(table, dir, chunk_rows: 3_000)
      read = Vortex.collect!(file)
      # Without a dictionary somewhere, this would test nothing.
      assert inspect(Array.tree(read), limit: :infinity) =~ "dict"
      on = [where: Vortex.expr(on)]

      for source <- [file, dataset(table, dir), read, table, Array.slice!(read, 2_500, 6_000)] do
        kept =
          if match?(%Array{length: 6_000}, source),
            do: Enum.slice(rows, 2_500, 6_000),
            else: rows

        aggregate =
          if is_struct(source, Array), do: &Array.aggregate!/2, else: &Vortex.aggregate!/2

        for column <- [:text, :bytes, :mixed, :never], beside <- [[], [first: {:first, :id}]] do
          values = for row <- kept, value = row[column], do: value
          chosen = for row <- kept, row.on, value = row[column], do: value
          least = &Enum.min(&1, fn -> nil end)
          most = &Enum.max(&1, fn -> nil end)

          asked = [
            min: {:min, column},
            max: {:max, column},
            distinct: {:count_distinct, column},
            min_on: {:min, column, on},
            max_on: {:max, column, on},
            distinct_on: {:count_distinct, column, on},
            count: {:count, column},
            sum: {:sum, :val}
          ]

          wanted = %{
            min: least.(values),
            max: most.(values),
            distinct: values |> Enum.uniq() |> length(),
            min_on: least.(chosen),
            max_on: most.(chosen),
            distinct_on: chosen |> Enum.uniq() |> length(),
            count: length(values),
            sum: kept |> Enum.map(& &1.val) |> Enum.sum()
          }

          found = source |> aggregate.(asked ++ beside) |> Map.delete(:first)
          assert found == wanted

          for {name, spec} <- Keyword.drop(asked, [:sum]) do
            assert aggregate.(source, [{name, spec}]) == %{name => wanted[name]}
          end
        end

        groups = Enum.group_by(kept, & &1.on)

        by =
          if is_struct(source, Array), do: &Array.group_by!/3, else: &Vortex.group_by!/3

        found = source |> by.(:on, low: {:min, :mixed}, high: {:max, :mixed}) |> Array.to_rows!()

        for %{"on" => value, "low" => low, "high" => high} <- found do
          texts = for row <- groups[value], row.mixed, do: row.mixed
          assert {low, high} == {Enum.min(texts), Enum.max(texts)}
        end
      end
    end

    test "still keeps long extremes and distinct values within :max_bytes", %{tmp_dir: dir} do
      texts = for row <- 1..4_000, do: String.duplicate("#{rem(row, 5)}", 10_000)
      file = open(Array.from_columns!(t: texts), dir)

      assert %{t: "4" <> _} = Vortex.aggregate!(file, [t: {:max, :t}], max_bytes: 20_000)

      for operation <- [:max, :count_distinct] do
        assert {:error, %Error{code: :resource_limit}} =
                 Vortex.aggregate(file, [t: {operation, :t}], max_bytes: 5_000)
      end
    end
  end

  describe "rows split by :partition_by" do
    # A debug build is slow with so many rows, above all next to other tests.
    @tag timeout: 180_000
    test "are those of each key, in order", %{tmp_dir: dir} do
      # One key has most of the rows. The larger table is split by several threads, from 65,536
      # rows on. They get decoded columns, so that one source is enough for it.
      for {count, keys} <- [{66_000, 12}, {300, 100}, {100, 3}, {100, 1}, {0, 1}] do
        rows =
          for id <- Enum.take(0..66_000, count) do
            text = if rem(id, 5) > 0, do: "text #{rem(id, 300)}"
            longer = if rem(id, 3) == 0, do: "a longer text with the number #{id}"

            %{
              "key" => if(rem(id, 2) == 0, do: 0, else: rem(id * 7, keys)),
              "id" => id,
              "text" => text,
              "longer" => longer,
              "on" => if(rem(id, 7) > 0, do: rem(id, 2) == 0),
              "list" => if(rem(id, 4) > 0, do: List.duplicate(longer, rem(id, 3))),
              "map" => %{"id" => id, "text" => text}
            }
          end

        text = {:nullable, :utf8}

        schema = [
          key: :i64,
          id: :i64,
          text: text,
          longer: text,
          on: {:nullable, :bool},
          list: {:nullable, {:list, text}},
          map: {:struct, [{"id", :i64}, {"text", text}]}
        ]

        table = Array.from_rows!(rows, schema: schema)
        read = table |> open(dir, chunk_rows: 20_000) |> Vortex.collect!()

        for {table, name} <- [{read, "read"}, {table, "plain"}],
            count < 66_000 or name == "read" do
          folder = Path.join(dir, "#{name} #{count} #{keys}")
          Vortex.write!(folder, table, partition_by: :key)
          groups = Enum.group_by(rows, & &1["key"], &Map.delete(&1, "key"))
          assert length(Path.wildcard(folder <> "/*/*")) == map_size(groups)

          for {key, rows} <- groups do
            file = Vortex.read!(Path.join(folder, "key=#{key}/part-0.vortex"))
            assert Array.to_rows!(file) == rows
          end
        end
      end
    end
  end
end
