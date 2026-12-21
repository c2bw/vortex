defmodule Vortex.ExpressionsTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Native}
  import Vortex.Expr

  @rows 3_000
  @chunk 256
  @strings ["Hello", "a%b_c", "", "héllo\0x", "naïve ü", "HELLO world", "x_y", "\\%"]

  @schema [
    {"id", :u32},
    {"s", {:nullable, :utf8}},
    {"n", {:nullable, :i32}},
    {"m", {:nullable, :i32}},
    {"d", :i32},
    {"l", {:nullable, {:list, {:nullable, :i64}}}},
    {"f", {:nullable, :f64}},
    {"b", {:nullable, :bool}}
  ]

  setup_all do
    rows =
      for id <- 0..(@rows - 1) do
        %{
          "id" => id,
          "s" => if(rem(id, 11) == 0, do: nil, else: Enum.at(@strings, rem(id, 8))),
          "n" => if(rem(id, 7) == 0, do: nil, else: id - 1_500),
          "m" => if(rem(id, 5) == 0, do: nil, else: rem(id * 37, 1_000)),
          "d" => rem(id, 9) + 1,
          "l" =>
            case rem(id, 6) do
              0 -> nil
              1 -> []
              2 -> [nil, rem(id, 4)]
              _ -> Enum.to_list(0..rem(id, 5))
            end,
          "f" =>
            Enum.at([:nan, :infinity, :neg_infinity, -0.0, 0.0, 1.5, nil, id / 7], rem(id, 8)),
          "b" => Enum.at([true, false, nil], rem(id, 3))
        }
      end

    columns = for {name, _} <- @schema, do: {name, Enum.map(rows, & &1[name])}
    array = Array.from_columns!(columns, schema: @schema)

    dir =
      Path.join(System.tmp_dir!(), "vortex-expr-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    path = Path.join(dir, "rows.vortex")
    :ok = Vortex.write(path, array, chunk_rows: @chunk)
    %{rows: rows, array: array, path: path}
  end

  # Each case: expression, then an independent per-row reference.
  defp cases do
    like_ref = fn pattern, ci ->
      regex =
        pattern
        |> then(&Regex.scan(~r/\\.|%|_|[^\\%_]+/u, &1))
        |> Enum.map_join(fn
          ["%"] -> ".*"
          ["_"] -> "."
          ["\\" <> c] -> Regex.escape(c)
          [text] -> Regex.escape(text)
        end)

      Regex.compile!("\\A" <> regex <> "\\z", if(ci, do: "isu", else: "su"))
    end

    str = fn f -> fn row -> if row["s"] == nil, do: nil, else: f.(row["s"]) end end

    [
      {"if_else", if_else(col("b"), col("n"), col("m")),
       fn r -> if r["b"] == true, do: r["n"], else: r["m"] end},
      {"coalesce", coalesce([col("n"), col("m"), lit(-1, :i32)]),
       fn r -> r["n"] || r["m"] || -1 end},
      {"starts_with", starts_with(col("s"), "He"), str.(&String.starts_with?(&1, "He"))},
      {"starts_with escaped", starts_with(col("s"), "a%"), str.(&String.starts_with?(&1, "a%"))},
      {"contains underscore", contains(col("s"), "_"), str.(&String.contains?(&1, "_"))},
      {"contains backslash", contains(col("s"), "\\%"), str.(&String.contains?(&1, "\\%"))},
      {"ends_with NUL", ends_with(col("s"), "\0x"), str.(&String.ends_with?(&1, "\0x"))},
      {"like", like(col("s"), "h_llo%"), str.(&(&1 =~ like_ref.("h_llo%", false)))},
      {"ilike", ilike(col("s"), "h_llo%"), str.(&(&1 =~ like_ref.("h_llo%", true)))},
      {"strpos", strpos(col("s"), "l"),
       str.(fn s ->
         case :binary.match(s, "l") do
           {at, _} -> String.length(binary_part(s, 0, at)) + 1
           :nomatch -> 0
         end
       end)},
      {"lower", lower(col("s")), str.(&String.downcase/1)},
      {"byte_length", byte_length(col("s")), str.(&byte_size/1)},
      {"list_length", list_length(col("l")), fn r -> r["l"] && length(r["l"]) end},
      {
        "list_contains",
        list_contains(col("l"), lit(3, :i64)),
        # Upstream ignores null elements: no match is false, not unknown.
        fn r -> if r["l"] == nil, do: nil, else: 3 in r["l"] end
      },
      {"is_nan", is_nan(col("f")), fn r -> if r["f"] == nil, do: nil, else: r["f"] == :nan end},
      {"integer divide", divide(col("n"), col("d")), fn r -> r["n"] && div(r["n"], r["d"]) end},
      {"three-valued and", all_of(col("b"), gt(col("n"), lit(0, :i32))),
       fn r ->
         pos = r["n"] && r["n"] > 0

         cond do
           r["b"] == false or pos == false -> false
           r["b"] == nil or pos == nil -> nil
           true -> true
         end
       end},
      {"widening cast", add(cast(col("n"), {:nullable, :i64}), lit(5_000_000_000, :i64)),
       fn r -> r["n"] && r["n"] + 5_000_000_000 end}
    ]
  end

  defp values!(array, expr), do: array |> Array.evaluate!(expr) |> Array.to_list!()

  defp scan!(path, expr, opts \\ []) do
    Vortex.with_file!(path, fn file ->
      file
      |> Vortex.scan()
      |> Vortex.select([alias_as(expr, "r")])
      |> then(&if(opts[:filter], do: Vortex.filter(&1, opts[:filter]), else: &1))
      |> Vortex.collect!()
      |> Array.child!("r")
      |> Array.to_list!()
    end)
  end

  test "H4 functions agree with independent references in plain, sliced, compressed and scanned forms",
       %{rows: rows, array: array, path: path} do
    compressed = Vortex.read!(path)

    refute Array.encoding(Array.child!(compressed, "s")) ==
             Array.encoding(Array.child!(array, "s"))

    offset = @chunk - 17
    sliced = Array.slice!(compressed, offset, 2 * @chunk + 3)

    for {name, expr, reference} <- cases() do
      expected = Enum.map(rows, reference)
      assert values!(array, expr) == expected, "#{name}: plain"
      assert values!(compressed, expr) == expected, "#{name}: compressed file read"

      assert values!(sliced, expr) == Enum.slice(expected, offset, 2 * @chunk + 3),
             "#{name}: slice"

      assert scan!(path, expr) == expected, "#{name}: scan"
    end
  end

  test "H4 functions filter scans natively", %{rows: rows, path: path} do
    predicate = all_of(starts_with(col("s"), "h"), is_valid(coalesce(col("n"), col("m"))))

    expected =
      for r <- rows,
          r["s"] != nil and String.starts_with?(r["s"], "h") and (r["n"] || r["m"]) != nil,
          do: r["id"]

    assert scan!(path, col("id"), filter: predicate) == expected
    assert expected != []
  end

  test "H4 coalesce keeps precise nullability", %{array: array} do
    assert :i32 = array |> Array.evaluate!(coalesce(col("n"), lit(0, :i32))) |> Array.dtype()

    assert {:nullable, :i32} =
             array |> Array.evaluate!(coalesce(col("n"), col("m"))) |> Array.dtype()

    assert :i32 = array |> Array.evaluate!(coalesce(col("n"), col("d"))) |> Array.dtype()
  end

  @errors [
    {"overflow", add(col("n"), lit(2_147_483_647, :i32)), :overflow},
    {"division by zero", divide(col("d"), subtract(col("d"), col("d"))), :division_by_zero},
    {"literal zero divisor", divide(col("n"), lit(0, :i32)), :division_by_zero},
    {"MIN / -1", divide(lit(-2_147_483_648, :i32), lit(-1, :i32)), :overflow},
    {"mixed widths", add(col("n"), lit(1, :i64)), :type_mismatch},
    {"string arithmetic", add(col("s"), col("s")), :type_mismatch},
    {"if_else non-boolean condition", if_else(col("n"), col("n"), col("m")), :type_mismatch},
    {"if_else branch types", if_else(col("b"), col("n"), col("s")), :type_mismatch},
    {"coalesce types", coalesce(col("n"), col("s")), :type_mismatch},
    {"string predicate on integer", starts_with(col("n"), "1"), :type_mismatch},
    {"list element type", list_contains(col("l"), lit(1, :i32)), :type_mismatch},
    {"is_nan on integer", is_nan(col("n")), :type_mismatch},
    {"in_set element type", in_set(col("n"), [1], :i64), :type_mismatch},
    {"narrowing cast", cast(col("n"), {:nullable, :i16}), :invalid_cast},
    {"float to integer cast", cast(col("f"), {:nullable, :i64}), :invalid_cast},
    {"missing field", col("missing"), :invalid_expression},
    {"integer to narrow float cast", cast(col("n"), :f32), :invalid_cast},
    {"float division of strings", float_divide(col("s"), 2), :type_mismatch}
  ]

  test "H4 error classes are distinct in direct evaluation and scans", %{array: array, path: path} do
    for {name, expr, code} <- @errors do
      direct =
        with {:ok, result} <- Array.evaluate(array, expr), do: Array.to_list(result)

      assert {:error, %Error{code: ^code}} = direct, "#{name}: direct"

      scanned =
        Vortex.with_file!(path, fn file ->
          with {:ok, result} <-
                 file |> Vortex.scan() |> Vortex.select([alias_as(expr, "r")]) |> Vortex.collect() do
            result |> Array.child!("r") |> Array.to_list()
          end
        end)

      assert {:error, %Error{code: ^code}} = scanned, "#{name}: scan"
    end

    # A zero divisor inside a scan predicate fails the scan with the same code.
    assert {:error, %Error{code: :division_by_zero}} =
             Vortex.with_file!(path, fn file ->
               file
               |> Vortex.scan()
               |> Vortex.filter(gt(divide(col("d"), subtract(col("d"), col("d"))), lit(0, :i32)))
               |> Vortex.collect()
             end)

    assert {:ok, _} = Array.evaluate(array, divide(col("n"), col("d")))
    assert {:ok, 0} = Native.active_jobs()
  end

  describe "H4 floating-point truth table" do
    setup do
      table = "test/fixtures/float_truth_table.json" |> File.read!() |> Jason.decode!()
      values = Enum.map(table["values"], &float/1)

      %{
        table: table,
        values: values,
        array: Array.from_columns!([{"x", values}], schema: [{"x", {:nullable, :f64}}])
      }
    end

    test "comparisons, arithmetic and is_nan match the checked-in table", %{
      table: table,
      array: array
    } do
      dir =
        Path.join(
          System.tmp_dir!(),
          "vortex-float-#{Base.encode16(:crypto.strong_rand_bytes(6))}"
        )

      File.mkdir!(dir)
      on_exit(fn -> File.rm_rf!(dir) end)
      path = Path.join(dir, "floats.vortex")
      :ok = Vortex.write(path, array)

      checks =
        for {op, by_rhs} <- table["comparisons"], {rhs, expected} <- by_rhs do
          {"#{op} #{rhs}",
           apply(Vortex.Expr, String.to_atom(op), [col("x"), lit(float(rhs), :f64)]), expected}
        end ++
          for {op, by_rhs} <- table["arithmetic"], {rhs, expected} <- by_rhs do
            {"#{op} #{rhs}",
             apply(Vortex.Expr, String.to_atom(op), [col("x"), lit(float(rhs), :f64)]),
             Enum.map(expected, &float/1)}
          end ++ [{"is_nan", is_nan(col("x")), table["is_nan"]}]

      for {name, expr, expected} <- checks do
        assert values!(array, expr) == expected, "#{name}: direct"
        assert scan!(path, expr) == expected, "#{name}: scan"
      end
    end

    test "reductions match the checked-in table", %{table: table} do
      for %{"input" => input} = row <- table["reductions"] do
        array = Array.from_list!(Enum.map(input, &float/1), dtype: {:nullable, :f64})

        for op <- ~w(sum min max null_count) do
          expected = if op == "null_count", do: row[op], else: float(row[op])

          assert {:ok, ^expected} = apply(Array, String.to_atom(op), [array]),
                 "#{op} #{inspect(input)}"
        end
      end
    end
  end

  test "H4 integer reductions widen and report overflow" do
    assert {:ok, 254} = Array.sum(Array.from_list!([127, 127], dtype: :i8))

    assert {:error, %Error{code: :overflow}} =
             Array.sum(Array.from_list!([9_223_372_036_854_775_807, 1], dtype: :i64))
  end

  defp float(nil), do: nil
  defp float("nan"), do: :nan
  defp float("inf"), do: :infinity
  defp float("-inf"), do: :neg_infinity
  defp float("-0.0"), do: -0.0
  defp float(text) when is_binary(text), do: String.to_float(text)
  defp float(number), do: number
end
