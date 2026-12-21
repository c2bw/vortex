defmodule Vortex.PropertyTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Vortex.{Array, Expr}

  @regressions Path.expand("../fixtures/property_regressions.json", __DIR__)

  @table_schema [
    {"id", :u64},
    {"a", {:nullable, :i32}},
    {"b", {:nullable, :i32}},
    {"s", {:nullable, :utf8}},
    {"flag", {:nullable, :bool}}
  ]

  # Generators with built-in StreamData shrinking

  defp typed_vector_gen do
    one_of([
      {constant(:bool), list_of(boolean(), max_length: 64)},
      {constant({:nullable, :bool}), list_of(maybe_nil(boolean()), max_length: 64)},
      {constant(:i8), list_of(integer(-128..127), max_length: 64)},
      {constant({:nullable, :i16}), list_of(maybe_nil(integer(-32_768..32_767)), max_length: 64)},
      {constant(:i32), list_of(integer(-1_000_000..1_000_000), max_length: 64)},
      {constant({:nullable, :i64}),
       list_of(maybe_nil(integer(-1_000_000_000..1_000_000_000)), max_length: 64)},
      {constant(:u8), list_of(integer(0..255), max_length: 64)},
      {constant({:nullable, :u16}), list_of(maybe_nil(integer(0..65_535)), max_length: 64)},
      {constant(:u32), list_of(integer(0..1_000_000), max_length: 64)},
      {constant({:nullable, :u64}),
       list_of(maybe_nil(integer(0..1_000_000_000)), max_length: 64)},
      {constant({:nullable, :f64}),
       list_of(maybe_nil(float(min: -10_000.0, max: 10_000.0)), max_length: 64)},
      {constant({:nullable, :utf8}),
       list_of(maybe_nil(string(:printable, max_length: 24)), max_length: 48)},
      {constant({:nullable, :binary}),
       list_of(maybe_nil(binary(max_length: 24)), max_length: 48)},
      {constant({:list, {:nullable, :i32}}),
       list_of(list_of(maybe_nil(integer(-100..100)), max_length: 6), max_length: 32)}
    ])
  end

  defp maybe_nil(inner) do
    frequency([{1, constant(nil)}, {4, inner}])
  end

  defp row_gen do
    fixed_map(%{
      "a" => maybe_nil(one_of([integer(-20..20), member_of([-2_147_483_648, 0, 2_147_483_647])])),
      "b" => maybe_nil(integer(-20..20)),
      "s" => maybe_nil(string([?a..?f, ?0..?3, ?_], max_length: 10)),
      "flag" => maybe_nil(boolean())
    })
  end

  defp table_rows_gen(max_length) do
    bind(list_of(row_gen(), max_length: max_length), fn rows ->
      constant(
        rows
        |> Enum.with_index()
        |> Enum.map(fn {row, idx} -> Map.put(row, "id", idx) end)
      )
    end)
  end

  defp predicate_gen do
    leaf =
      one_of([
        map({member_of(["a", "b"]), integer(-20..20)}, fn {c, v} -> {:eq, c, v} end),
        map({member_of(["a", "b"]), integer(-20..20)}, fn {c, v} -> {:neq, c, v} end),
        map({member_of(["a", "b"]), integer(-20..20)}, fn {c, v} -> {:gt, c, v} end),
        map({member_of(["a", "b"]), integer(-20..20)}, fn {c, v} -> {:gte, c, v} end),
        map({member_of(["a", "b"]), integer(-20..20)}, fn {c, v} -> {:lt, c, v} end),
        map({member_of(["a", "b"]), integer(-20..20)}, fn {c, v} -> {:lte, c, v} end),
        map(member_of(["a", "b", "s", "flag"]), &{:is_null, &1}),
        map(member_of(["a", "b", "s", "flag"]), &{:is_valid, &1}),
        constant({:flag_true}),
        map(
          {member_of(["a", "b"]), list_of(integer(-20..20), min_length: 1, max_length: 4)},
          fn {c, vs} -> {:in_set, c, vs} end
        ),
        map(
          {member_of(["a", "b"]), integer(-20..20), integer(-20..20)},
          fn {c, fill, target} -> {:eq_coalesce, c, fill, target} end
        ),
        map(string([?a..?f], min_length: 1, max_length: 3), &{:starts_with, "s", &1}),
        map(string([?a..?f], min_length: 1, max_length: 3), &{:contains, "s", &1})
      ])

    tree(leaf, fn child ->
      one_of([
        map(child, &{:negate, &1}),
        map({child, child}, fn {l, r} -> {:and, l, r} end),
        map({child, child}, fn {l, r} -> {:or, l, r} end)
      ])
    end)
    |> scale(&min(&1, 12))
  end

  defp to_expr({:eq, c, v}), do: Expr.eq(Expr.col(c), Expr.lit(v, :i32))
  defp to_expr({:neq, c, v}), do: Expr.neq(Expr.col(c), Expr.lit(v, :i32))
  defp to_expr({:gt, c, v}), do: Expr.gt(Expr.col(c), Expr.lit(v, :i32))
  defp to_expr({:gte, c, v}), do: Expr.gte(Expr.col(c), Expr.lit(v, :i32))
  defp to_expr({:lt, c, v}), do: Expr.lt(Expr.col(c), Expr.lit(v, :i32))
  defp to_expr({:lte, c, v}), do: Expr.lte(Expr.col(c), Expr.lit(v, :i32))
  defp to_expr({:is_null, c}), do: Expr.is_null(Expr.col(c))
  defp to_expr({:is_valid, c}), do: Expr.is_valid(Expr.col(c))
  defp to_expr({:flag_true}), do: Expr.eq(Expr.col("flag"), Expr.lit(true, :bool))
  defp to_expr({:in_set, c, vs}), do: Expr.in_set(Expr.col(c), vs, :i32)

  defp to_expr({:eq_coalesce, c, fill, target}),
    do: Expr.eq(Expr.coalesce(Expr.col(c), Expr.lit(fill, :i32)), Expr.lit(target, :i32))

  defp to_expr({:starts_with, c, prefix}), do: Expr.starts_with(Expr.col(c), prefix)
  defp to_expr({:contains, c, sub}), do: Expr.contains(Expr.col(c), sub)
  defp to_expr({:negate, inner}), do: Expr.negate(to_expr(inner))
  defp to_expr({:and, l, r}), do: Expr.all_of(to_expr(l), to_expr(r))
  defp to_expr({:or, l, r}), do: Expr.any_of(to_expr(l), to_expr(r))

  # Independent 3-valued Kleene reference evaluator
  defp eval_pred({:eq, c, v}, row), do: cmp(row[c], v, &==/2)
  defp eval_pred({:neq, c, v}, row), do: cmp(row[c], v, &!=/2)
  defp eval_pred({:gt, c, v}, row), do: cmp(row[c], v, &>/2)
  defp eval_pred({:gte, c, v}, row), do: cmp(row[c], v, &>=/2)
  defp eval_pred({:lt, c, v}, row), do: cmp(row[c], v, &</2)
  defp eval_pred({:lte, c, v}, row), do: cmp(row[c], v, &<=/2)
  defp eval_pred({:is_null, c}, row), do: is_nil(row[c])
  defp eval_pred({:is_valid, c}, row), do: not is_nil(row[c])
  defp eval_pred({:flag_true}, row), do: row["flag"]

  defp eval_pred({:in_set, c, vs}, row) do
    case row[c] do
      nil -> nil
      val -> val in vs
    end
  end

  defp eval_pred({:eq_coalesce, c, fill, target}, row) do
    val = if is_nil(row[c]), do: fill, else: row[c]
    val == target
  end

  defp eval_pred({:starts_with, c, prefix}, row) do
    case row[c] do
      nil -> nil
      text -> String.starts_with?(text, prefix)
    end
  end

  defp eval_pred({:contains, c, sub}, row) do
    case row[c] do
      nil -> nil
      text -> String.contains?(text, sub)
    end
  end

  defp eval_pred({:negate, inner}, row) do
    case eval_pred(inner, row) do
      nil -> nil
      bool -> not bool
    end
  end

  defp eval_pred({:and, l, r}, row) do
    case {eval_pred(l, row), eval_pred(r, row)} do
      {false, _} -> false
      {_, false} -> false
      {true, true} -> true
      _ -> nil
    end
  end

  defp eval_pred({:or, l, r}, row) do
    case {eval_pred(l, row), eval_pred(r, row)} do
      {true, _} -> true
      {_, true} -> true
      {false, false} -> false
      _ -> nil
    end
  end

  defp cmp(nil, _v, _op), do: nil
  defp cmp(val, v, op), do: op.(val, v)

  defp encode_table(rows, opts) do
    rows
    |> Array.from_rows!(schema: @table_schema)
    |> Array.to_binary!(opts)
  end

  property "K1 encode/decode round-trips arbitrary typed nullable vectors across compression presets" do
    check all(
            {dtype, values} <- typed_vector_gen(),
            compression <- member_of([:default, :compact, :none]),
            chunk_rows <- integer(1..32),
            max_runs: 35
          ) do
      array = Array.from_list!(values, dtype: dtype)
      bytes = Array.to_binary!(array, compression: compression, chunk_rows: chunk_rows)
      decoded = Vortex.read!({:binary, bytes})
      assert Array.dtype(decoded) == dtype
      assert Array.length(decoded) == length(values)
      assert Array.to_list!(decoded) == values
    end
  end

  property "K1 compress and canonicalize preserve dtype, values and slices" do
    check all(
            {dtype, values} <- typed_vector_gen(),
            max_runs: 35
          ) do
      array = Array.from_list!(values, dtype: dtype)
      compressed = Array.compress!(array)
      canonical = Array.canonicalize!(compressed)

      assert Array.dtype(compressed) == dtype
      assert Array.dtype(canonical) == dtype
      assert Array.to_list!(compressed) == values
      assert Array.to_list!(canonical) == values

      len = length(values)

      if len > 0 do
        offset = div(len, 3)
        count = max(div(len, 2), 1)
        expected = Enum.slice(values, offset, count)
        assert Array.to_list!(Array.slice!(compressed, offset, count)) == expected
        assert Array.to_list!(Array.slice!(canonical, offset, count)) == expected
      end
    end
  end

  property "K1 reference take preserves arbitrary order and duplicates on arrays and files" do
    check all(
            rows <- table_rows_gen(48),
            raw_indices <- list_of(integer(0..100), max_length: 64),
            chunk_rows <- integer(1..16),
            max_runs: 30
          ) do
      indices =
        if rows == [], do: [], else: Enum.map(raw_indices, &rem(&1, length(rows)))

      expected = Enum.map(indices, &Enum.at(rows, &1))
      array = Array.from_rows!(rows, schema: @table_schema)
      assert Array.to_rows!(Array.take!(array, indices)) == expected

      bytes = Array.to_binary!(array, chunk_rows: chunk_rows)

      Vortex.with_file!({:binary, bytes}, fn file ->
        assert {:ok, taken} = Vortex.take(file, indices)
        assert Array.to_rows!(taken) == expected
      end)
    end
  end

  property "K1 scan agrees with independent 3-valued Kleene evaluator across range, filter, projection and limit" do
    check all(
            rows <- table_rows_gen(64),
            pred <- predicate_gen(),
            start <- integer(0..70),
            count <- integer(0..70),
            limit <- integer(0..70),
            projection <-
              member_of([["id"], ["id", "s"], ["b", "id"], ["id", "a", "b", "s", "flag"]]),
            chunk_rows <- integer(1..16),
            max_runs: 35
          ) do
      bytes = encode_table(rows, chunk_rows: chunk_rows)

      expected_rows =
        rows
        |> Enum.slice(start, count)
        |> Enum.filter(&(eval_pred(pred, &1) == true))
        |> Enum.take(limit)
        |> Enum.map(&Map.take(&1, projection))

      expected_cols =
        Map.new(projection, fn col -> {col, Enum.map(expected_rows, &Map.fetch!(&1, col))} end)

      Vortex.with_file!({:binary, bytes}, fn file ->
        plan =
          file
          |> Vortex.scan()
          |> Vortex.row_range(start, count)
          |> Vortex.filter(to_expr(pred))
          |> Vortex.select(projection)
          |> Vortex.limit(limit)

        actual = plan |> Vortex.collect!() |> Array.to_columns!()
        assert actual == expected_cols
      end)
    end
  end

  property "K1 collect agrees with concatenated stream across batch sizes and prefetch settings" do
    check all(
            rows <- table_rows_gen(64),
            pred <- predicate_gen(),
            batch_size <- integer(1..20),
            prefetch <- member_of([0, 2]),
            chunk_rows <- integer(1..12),
            max_runs: 30
          ) do
      bytes = encode_table(rows, chunk_rows: chunk_rows)

      Vortex.with_file!({:binary, bytes}, fn file ->
        plan =
          file
          |> Vortex.scan()
          |> Vortex.filter(to_expr(pred))
          |> Vortex.select(["id", "a", "s"])

        collected = plan |> Vortex.collect!() |> Array.to_rows!()

        streamed =
          plan
          |> Vortex.stream!(batch_size: batch_size, prefetch: prefetch)
          |> Enum.flat_map(&Array.to_rows!/1)

        assert streamed == collected
      end)
    end
  end

  test "K1 permanent minimized regression fixtures pass" do
    %{"cases" => cases} = @regressions |> File.read!() |> Jason.decode!()

    for %{"name" => name, "rows" => rows, "indices" => indices} = spec <- cases do
      [start, count] = spec["range"]
      limit = spec["limit"]
      pred = decode_pred(spec["predicate"])
      bytes = encode_table(rows, chunk_rows: 2)

      Vortex.with_file!({:binary, bytes}, fn file ->
        {:ok, taken} = Vortex.take(file, indices)
        assert Array.to_rows!(taken) == Enum.map(indices, &Enum.at(rows, &1)), name

        plan =
          file
          |> Vortex.scan()
          |> Vortex.row_range(start, count)
          |> Vortex.filter(to_expr(pred))
          |> Vortex.select(["id", "s"])
          |> Vortex.limit(limit)

        expected =
          rows
          |> Enum.slice(start, count)
          |> Enum.filter(&(eval_pred(pred, &1) == true))
          |> Enum.take(limit)
          |> Enum.map(&Map.take(&1, ["id", "s"]))

        assert Array.to_rows!(Vortex.collect!(plan)) == expected, name

        streamed =
          plan
          |> Vortex.stream!(batch_size: 1, prefetch: 0)
          |> Enum.flat_map(&Array.to_rows!/1)

        assert streamed == expected, name
      end)
    end
  end

  defp decode_pred(["negate", inner]), do: {:negate, decode_pred(inner)}
  defp decode_pred(["and", l, r]), do: {:and, decode_pred(l), decode_pred(r)}
  defp decode_pred(["or", l, r]), do: {:or, decode_pred(l), decode_pred(r)}
  defp decode_pred(["eq", ["coalesce", c, fill], target]), do: {:eq_coalesce, c, fill, target}
  defp decode_pred(["eq", c, v]), do: {:eq, c, v}
  defp decode_pred(["gt", c, v]), do: {:gt, c, v}
  defp decode_pred(["is_null", c]), do: {:is_null, c}
  defp decode_pred(["is_valid", c]), do: {:is_valid, c}
  defp decode_pred(["starts_with", c, prefix]), do: {:starts_with, c, prefix}
end
