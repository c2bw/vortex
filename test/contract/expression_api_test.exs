defmodule Vortex.ExpressionApiTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Expr}
  import Vortex.Expr

  @schema [
    {"id", :u32},
    {"price", {:nullable, :f64}},
    {"name", {:nullable, :utf8}},
    {"day", {:date, :days}},
    {"at", {:timestamp, :ms, "UTC"}},
    {"local", {:timestamp, :us, nil}},
    {"clock", {:time, :seconds}},
    {"amount", {:decimal, 10, 2}},
    {"tags", {:nullable, {:list, {:nullable, :i32}}}}
  ]

  setup_all do
    array =
      Array.from_columns!(
        [
          {"id", [1, 2, 3, 4]},
          {"price", [1.0, 2.5, nil, 5.0]},
          {"name", ["a", "b", nil, "d"]},
          {"day", [~D[1969-12-31], ~D[2024-02-29], 0, ~D[2026-01-01]]},
          {"at",
           [
             ~U[1969-12-31 23:59:59.999Z],
             ~U[2024-02-29 12:00:00Z],
             0,
             ~U[2026-01-01 00:00:00.000Z]
           ]},
          {"local", [~N[1970-01-01 00:00:00.000001], 2, 3, 4]},
          {"clock", [~T[00:00:01], ~T[23:59:59], 3, 4]},
          {"amount", [Decimal.new("1.5"), Decimal.new("-2"), 300, Decimal.new("4E+1")]},
          {"tags", [[1, 2], [], nil, [nil, 5]]}
        ],
        schema: @schema
      )

    %{array: array}
  end

  defp rows(array, predicate) do
    mask = Array.evaluate!(array, predicate)
    array |> Array.filter!(mask) |> Array.child!("id") |> Array.to_list!()
  end

  test "plain values take the dtype of the other operand", %{array: array} do
    assert rows(array, gte(col("id"), 3)) == [3, 4]
    assert rows(array, gt(2, col("id"))) == [1]
    assert rows(array, gt(col("price"), 2)) == [2, 4]
    assert rows(array, eq(col("name"), "b")) == [2]
    assert rows(array, in_set(col("id"), [1, 4])) == [1, 4]
    assert rows(array, eq(add(col("id"), 1), 3)) == [2]

    assert Array.to_list!(Array.evaluate!(array, coalesce(col("price"), 0))) == [
             1.0,
             2.5,
             0.0,
             5.0
           ]

    assert Array.to_list!(Array.evaluate!(array, if_else(eq(col("id"), 1), 9, col("id")))) == [
             9,
             2,
             3,
             4
           ]

    assert Array.to_list!(Array.evaluate!(array, list_contains(col("tags"), 5))) == [
             false,
             false,
             nil,
             true
           ]
  end

  test "calendar and Decimal values are exact", %{array: array} do
    assert rows(array, eq(col("day"), ~D[2024-02-29])) == [2]
    assert rows(array, lt(col("at"), ~U[1970-01-01 00:00:00Z])) == [1]
    assert rows(array, eq(col("local"), ~N[1970-01-01 00:00:00.000002])) == [2]
    assert rows(array, eq(col("clock"), ~T[23:59:59])) == [2]
    assert rows(array, eq(col("amount"), Decimal.new("40"))) == [4]
    assert rows(array, in_set(col("amount"), [Decimal.new("1.50"), Decimal.new("3")])) == [1, 3]
    assert Array.to_list!(Array.child!(array, "amount"), structs: false) == [150, -200, 300, 4000]

    assert Array.to_list!(Array.child!(array, "at"), structs: false) == [
             -1,
             1_709_208_000_000,
             0,
             1_767_225_600_000
           ]

    # An instant is the same in any zone.
    offset = %{
      ~U[2024-02-29 14:00:00Z]
      | utc_offset: 7200,
        time_zone: "Europe/Kyiv",
        zone_abbr: "EET"
    }

    assert rows(array, eq(col("at"), offset)) == [2]

    for {column, value, code} <- [
          {"at", ~U[2024-02-29 12:00:00.000001Z], :invalid_cast},
          {"clock", ~T[00:00:00.5], :invalid_cast},
          {"amount", Decimal.new("1.005"), :invalid_cast},
          {"amount", Decimal.new("NaN"), :type_mismatch},
          {"amount", 5, :type_mismatch},
          {"at", ~N[2024-02-29 12:00:00], :type_mismatch},
          {"local", ~U[2024-02-29 12:00:00Z], :type_mismatch},
          {"day", ~T[00:00:00], :type_mismatch},
          {"id", -1, :overflow},
          {"id", "1", :type_mismatch},
          {"id", 1.0, :type_mismatch},
          {"name", 1, :type_mismatch}
        ] do
      result = Array.evaluate(array, eq(col(column), value))
      assert {:error, %Error{code: ^code} = error} = result, "#{column} #{inspect(value)}"

      assert %{reason: :literal_mismatch, operator: :eq, dtype: _} = error.details
      assert error.message =~ "eq: a value does not fit"
    end
  end

  test "calendar lists are inferred, and structs come back", %{array: array} do
    assert Array.dtype(Array.from_list!([~D[2024-01-01], nil])) == {:nullable, {:date, :days}}
    assert Array.dtype(Array.from_list!([~T[00:00:00]])) == {:time, :us}
    assert Array.dtype(Array.from_list!([~N[2024-01-01 00:00:00]])) == {:timestamp, :us, nil}
    assert Array.dtype(Array.from_list!([~U[2024-01-01 00:00:00Z]])) == {:timestamp, :us, "UTC"}
    assert {:error, %Error{code: :schema_mismatch}} = Array.from_list([~D[2024-01-01], 1])

    assert %{
             "id" => 2,
             "day" => ~D[2024-02-29],
             "at" => ~U[2024-02-29 12:00:00.000Z],
             "local" => ~N[1970-01-01 00:00:00.000002],
             "clock" => ~T[23:59:59],
             "amount" => amount
           } = array |> Array.to_rows!() |> Enum.at(1)

    assert Decimal.equal?(amount, "-2.00")
    assert amount.exp == -2

    columns = Array.to_columns!(array, columns: ["day", "price"])
    assert hd(columns["day"]) == ~D[1969-12-31]
    assert columns["price"] == [1.0, 2.5, nil, 5.0]

    day = Array.child!(array, "day")
    assert Array.min(day) == {:ok, ~D[1969-12-31]}
    assert Array.at(day, 1) == {:ok, ~D[2024-02-29]}
    assert {:ok, sum} = array |> Array.child!("amount") |> Array.sum()
    assert Decimal.equal?(sum, "42.5")

    # Nested values convert too. Nanoseconds have no exact struct and stay integers.
    nested = Array.from_list!([[0, nil]], dtype: {:list, {:nullable, {:date, :days}}})
    assert Array.to_list!(nested) == [[~D[1970-01-01], nil]]
    nanos = Array.from_list!([1], dtype: {:timestamp, :ns, "UTC"})
    assert Array.to_list!(nanos) == [1]

    far = Array.from_list!([9_000_000_000_000_000_000], dtype: {:timestamp, :seconds, nil})
    assert {:error, %Error{code: :overflow}} = Array.to_list(far)
  end

  test "between, list_sum, pack and exclude", %{array: array} do
    assert rows(array, between(col("id"), 2, 3)) == [2, 3]
    assert rows(array, between(col("day"), ~D[1970-01-01], ~D[2025-01-01])) == [2, 3]
    assert Array.to_list!(Array.evaluate!(array, list_sum(col("tags")))) == [3, nil, nil, 5]

    packed = pack([{"key", col("id")}, {"double", multiply(col("id"), 2)}])
    packed = Array.evaluate!(array, packed)
    assert Array.dtype(packed) == {:struct, [{"key", :u32}, {"double", :u32}]}
    assert hd(Array.to_list!(packed)) == %{"key" => 1, "double" => 2}
    assert_raise ArgumentError, fn -> pack([{"a", col("id")}, {"a", col("id")}]) end
    assert_raise ArgumentError, fn -> pack([]) end

    rest =
      Array.evaluate!(array, exclude(root(), ["at", "local", "clock", "amount", "tags", "day"]))

    assert Enum.map(elem(Array.dtype(rest), 1), &elem(&1, 0)) == ["id", "price", "name"]

    assert {:error, %Error{code: :invalid_expression, details: %{path: ["zz"]}}} =
             Array.evaluate(array, exclude(root(), ["zz"]))

    assert {:error, %Error{code: :type_mismatch}} = Array.evaluate(array, list_sum(col("id")))

    assert {:error, %Error{code: :type_mismatch}} =
             Array.evaluate(array, exclude(col("id"), ["a"]))
  end

  test "plain values need an expression beside them" do
    assert_raise ArgumentError, ~r/lit\/2/, fn -> eq(1, 2) end
    assert_raise ArgumentError, ~r/is_null/, fn -> eq(col("a"), nil) end
    assert_raise ArgumentError, fn -> eq(col("a"), %{}) end
  end

  test "expressions and plans read like the code that builds them", %{array: array} do
    expr =
      all_of([
        gte(col("status"), 500),
        eq(path(["a", "b"]), lit(1, :u8)),
        negate(like(col("n"), "x%")),
        in_set(col("k"), [1], :u8)
      ])

    assert inspect(expr) ==
             ~s|#Vortex.Expr<all_of(all_of(all_of(gte(col("status"), 500), | <>
               ~s|eq(path(["a", "b"]), lit(1, :u8))), negate(like(col("n"), "x%"))), | <>
               ~s|in_set(col("k"), [1], :u8))>|

    assert inspect(exclude(pack([{"a", root()}]), ["b"])) ==
             ~s|#Vortex.Expr<exclude(pack([{"a", root()}]), ["b"])>|

    {:ok, file} = array |> Array.to_binary!() |> then(&Vortex.open({:binary, &1}))

    plan =
      file
      |> Vortex.scan()
      |> Vortex.filter(gt(col("id"), 1))
      |> Vortex.select(["id", {"n", col("name")}])
      |> Vortex.row_range(0, 3)
      |> Vortex.limit(2)

    assert inspect(plan) ==
             ~s|#Vortex.Scan<binary, filter: gt(col("id"), 1), | <>
               ~s|select: ["id", {"n", col("name")}], row_range: {0, 3}, limit: 2>|

    assert inspect(Vortex.scan(file)) == "#Vortex.Scan<binary>"
    assert Vortex.collect!(plan) |> Array.to_rows!() |> length() == 2

    assert {:ok, %{required_fields: [["id"], ["name"]]}} =
             file
             |> Vortex.scan()
             |> Vortex.select([{"p", pack([{"a", col("id")}, {"b", col("name")}])}])
             |> Vortex.explain()
  end

  test "the new forms survive the portable and upstream formats", %{array: array} do
    for expr <- [
          gte(col("id"), 3),
          eq(col("day"), ~D[2024-02-29]),
          eq(col("at"), lit(~U[2024-02-29 12:00:00Z], {:timestamp, :ms, "UTC"})),
          eq(col("local"), ~N[1970-01-01 00:00:00.000002]),
          eq(col("clock"), ~T[23:59:59]),
          eq(col("amount"), Decimal.new("-2")),
          in_set(col("name"), ["a", "b"]),
          lt(col("price"), :infinity),
          between(col("price"), 1, 3.5),
          list_sum(col("tags")),
          pack([{"a", col("id")}, {"b", is_null(col("name"))}]),
          exclude(root(), ["id"])
        ] do
      expected = array |> Array.evaluate!(expr) |> Array.to_list!()

      decoded = expr |> to_portable() |> Jason.encode!() |> Jason.decode!() |> from_portable()
      assert {:ok, %Expr{} = decoded} = decoded
      assert array |> Array.evaluate!(decoded) |> Array.to_list!() == expected

      assert {:ok, bytes} = to_upstream(expr, Array.dtype(array))
      assert array |> Array.evaluate!(from_upstream(bytes)) |> Array.to_list!() == expected
    end
  end

  test "many conditions join into one", %{array: array} do
    bytes = Array.to_binary!(Array.from_columns!(id: 1..500))

    Vortex.with_file!({:binary, bytes}, fn file ->
      for count <- [2, 3, 33, 200] do
        equal = for id <- 1..count, do: eq(col("id"), id)
        assert file |> Vortex.filter(any_of(equal)) |> Vortex.count!() == count

        assert file
               |> Vortex.filter(List.foldr(equal, eq(col("id"), 1), &any_of/2))
               |> Vortex.count!() == count

        rest = Enum.reduce(1..count, file, &Vortex.filter(&2, neq(col("id"), &1)))
        assert Vortex.count!(rest) == 500 - count
        assert Vortex.min!(rest, :id) == count + 1
      end

      too_many = for id <- 1..600, do: eq(col("id"), id)

      assert {:error, %Error{code: :resource_limit, message: message}} =
               file |> Vortex.filter(any_of(too_many)) |> Vortex.count()

      assert message =~ "1,024"
    end)

    # Unknown stays unknown wherever it stands in the chain.
    unknown = eq(lit(nil, {:nullable, :i64}), 1)
    yes = eq(col("id"), col("id"))

    for {join, value} <- [{&any_of/1, true}, {&all_of/1, nil}] do
      joined = join.(List.duplicate(yes, 20) ++ [unknown] ++ List.duplicate(yes, 20))
      assert array |> Array.evaluate!(joined) |> Array.to_list!() |> Enum.uniq() == [value]
    end
  end

  test "the deepest expressions fit a dirty scheduler's stack", %{array: array} do
    flag = eq(col("id"), 1)

    for wrap <- [
          &any_of(&1, flag),
          &any_of(flag, &1),
          &all_of(any_of(&1, flag), flag),
          &all_of(List.duplicate(flag, 5) ++ [any_of(List.duplicate(flag, 5) ++ [&1])]),
          &negate/1,
          &if_else(&1, flag, true),
          &if_else(flag, &1, true),
          &coalesce(&1, false),
          &eq(&1, true),
          &eq(child(pack([{"a", &1}])), true)
        ],
        depth <- [10, 29, 600] do
      expr = Enum.reduce(1..depth, flag, fn _, acc -> wrap.(acc) end)

      case Array.evaluate(array, expr) do
        {:ok, result} -> assert length(Array.to_list!(result)) == 4
        {:error, error} -> assert error.code in [:resource_limit, :invalid_expression]
      end
    end
  end

  # A struct inside a comparison: one field left after excluding none.
  defp child(packed), do: is_valid(exclude(packed, []))
end
