defmodule Vortex.AggregateTest do
  use ExUnit.Case, async: false

  import Vortex.Expr
  alias Vortex.{Array, Error, Storage}

  setup_all do
    rows = 0..9_999

    array =
      Array.from_columns!(
        [
          {"id", Enum.to_list(rows)},
          {"n", Enum.map(rows, &if(rem(&1, 3) == 0, do: nil, else: &1 - 5_000))},
          {"f", Enum.map(rows, &if(&1 == 7, do: :nan, else: &1 / 2))},
          {"s", Enum.map(rows, &String.pad_leading("#{&1}", 100, "0"))},
          {"day", Enum.to_list(rows)},
          {"money", Enum.to_list(rows)},
          {"none", Enum.map(rows, fn _ -> nil end)},
          {"big", Enum.map(rows, fn _ -> 9_000_000_000_000_000_000 end)},
          {"list", Enum.map(rows, &[&1])}
        ],
        schema: [
          {"id", :u32},
          {"n", {:nullable, :i32}},
          {"f", :f64},
          {"s", :utf8},
          {"day", {:date, :days}},
          {"money", {:decimal, 12, 2}},
          {"none", {:nullable, :i64}},
          {"big", :i64},
          {"list", {:list, :u32}}
        ]
      )

    dir =
      Path.join(System.tmp_dir!(), "vortex-agg-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    path = Path.join(dir, "rows.vortex")
    :ok = Vortex.write(path, array, chunk_rows: 1_000)
    %{array: array, path: path, plan: Vortex.scan(Vortex.open!(path))}
  end

  test "aggregates match a collected column for every plan shape", %{plan: plan} do
    plans = [
      plan,
      Vortex.filter(plan, gt(col("id"), 4_321)),
      Vortex.row_range(plan, 1_500, 3_000),
      plan |> Vortex.filter(gte(col("f"), 100.0)) |> Vortex.limit(50),
      Vortex.filter(plan, gt(col("id"), 1_000_000)),
      Vortex.limit(plan, 0)
    ]

    for plan <- plans, name <- ~w(id n f s day money none), op <- [:min, :max, :sum] do
      column = plan |> Vortex.select([name]) |> Vortex.collect!() |> Array.child!(name)

      case {apply(Array, op, [column]), apply(Vortex, op, [plan, name])} do
        {{:ok, expected}, actual} ->
          assert actual == {:ok, expected}, "#{op} #{name} #{inspect(plan)}"

        {{:error, expected}, {:error, actual}} ->
          assert actual.code == expected.code

        # A plan without rows has nothing to reject.
        {expected, actual} ->
          flunk("#{op} #{name}: #{inspect(expected)} and #{inspect(actual)}")
      end
    end
  end

  test "expressions, selected names and structs", %{plan: plan} do
    assert Vortex.sum(plan, multiply(cast(col("id"), :u64), 2)) == {:ok, 99_990_000}
    assert Vortex.max(plan, "day") == {:ok, Date.add(~D[1970-01-01], 9_999)}
    assert {:ok, total} = Vortex.sum(plan, "money")
    assert Decimal.equal?(total, "499950.00")

    selected = Vortex.select(plan, ["id", {"double", add(col("id"), col("id"))}])
    assert Vortex.max(selected, "double") == {:ok, 19_998}

    assert {:error, %Error{code: :invalid_expression, details: %{path: ["n"]}}} =
             Vortex.max(selected, "n")

    assert {:error, %Error{code: :invalid_expression}} = Vortex.max(plan, "missing")
    assert {:error, %Error{code: :overflow}} = Vortex.sum(plan, "big")
  end

  test "values without an order are refused, not reported as empty", %{plan: plan, array: array} do
    for op <- [:min, :max] do
      assert {:error, %Error{code: :unsupported_operation}} = apply(Vortex, op, [plan, "list"])
      assert {:error, %Error{code: :unsupported_operation}} = apply(Array, op, [array])
      assert {:error, %Error{code: :unsupported_operation}} = apply(Vortex, op, [plan, root()])
    end
  end

  test "an exact footer extreme needs no data", %{path: path} do
    server = Vortex.Test.RangeServer.start(File.read!(path))
    on_exit(fn -> Vortex.Test.RangeServer.stop(server) end)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 0)
    plan = Vortex.scan(Vortex.open!(Storage.object(client, "rows.vortex")))
    {:ok, %{requests: before}} = Storage.stats(client)
    assert Vortex.max(plan, "id") == {:ok, 9_999}
    assert Vortex.min(plan, "day") == {:ok, ~D[1970-01-01]}
    assert {:ok, %{requests: ^before}} = Storage.stats(client)

    # The footer may hold a truncated string, so the column is read.
    assert Vortex.max(plan, "s") == {:ok, String.pad_leading("9999", 100, "0")}
    assert {:ok, %{requests: later}} = Storage.stats(client)
    assert later > before
  end

  test "concat joins arrays of one dtype", %{array: array} do
    parts = for start <- [0, 4_000, 8_000], do: Array.slice!(array, start, 4_000)
    joined = Array.concat!(parts)
    assert Array.length(joined) == 10_000
    assert Array.to_list!(Array.child!(joined, "n")) == Array.to_list!(Array.child!(array, "n"))
    assert Array.concat!([array]) |> Array.length() == 10_000

    ints = Array.from_list!([1])
    assert {:error, %Error{code: :schema_mismatch} = error} = Array.concat([ints, array])
    assert error.message =~ "becomes"

    assert {:error, %Error{code: :schema_mismatch}} =
             Array.concat([ints, Array.from_list!([nil, 1])])

    assert {:error, %Error{code: :resource_limit}} = Array.concat(parts, max_rows: 9_999)
  end

  test "tables are readable through Table", %{array: array} do
    small = Array.slice!(array, 1, 2)

    assert {:columns, %{columns: ["id" | _], count: 2}, _} = Table.Reader.init(small)
    assert Table.Reader.init(Array.from_list!([1])) == :none

    assert [%{"id" => 1, "day" => ~D[1970-01-02], "money" => money}, %{"id" => 2}] =
             small |> Table.to_rows() |> Enum.to_list()

    assert Decimal.equal?(money, "0.01")
  end
end
