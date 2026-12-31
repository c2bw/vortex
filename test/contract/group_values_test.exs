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
end
