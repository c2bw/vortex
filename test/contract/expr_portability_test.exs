defmodule Vortex.ExprPortabilityTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error}
  import Vortex.Expr

  @schema [
    {"id", :u32},
    {"n", {:nullable, :i32}},
    {"d", :i32},
    {"s", {:nullable, :utf8}},
    {"f", {:nullable, :f64}},
    {"l", {:nullable, {:list, {:nullable, :i64}}}},
    {"b", {:nullable, :bool}}
  ]

  setup_all do
    rows =
      for id <- 0..1_999 do
        %{
          "id" => id,
          "n" => if(rem(id, 7) == 0, do: nil, else: id - 1_000),
          "d" => rem(id, 5) + 1,
          "s" =>
            if(rem(id, 11) == 0,
              do: nil,
              else: Enum.at(["alpha", "beta", "a_b", "gamma"], rem(id, 4))
            ),
          "f" => if(rem(id, 13) == 0, do: nil, else: id / 4),
          "l" => if(rem(id, 6) == 0, do: nil, else: [rem(id, 3), id]),
          "b" => Enum.at([true, false, nil], rem(id, 3))
        }
      end

    columns = for {name, _} <- @schema, do: {name, Enum.map(rows, & &1[name])}
    array = Array.from_columns!(columns, schema: @schema)

    dir =
      Path.join(System.tmp_dir!(), "vortex-exprp-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    path = Path.join(dir, "rows.vortex")
    :ok = Vortex.write(path, array, chunk_rows: 500)
    %{array: array, path: path, scope: Array.dtype(array)}
  end

  # Every AST variant the library builds, applied to the fixture schema.
  defp variants do
    [
      root_child: col("id"),
      nested_path: path(["l"]),
      literal_i32: lit(-5, :i32),
      eq: eq(col("n"), lit(3, :i32)),
      neq: neq(col("n"), lit(3, :i32)),
      gt: gt(col("n"), lit(3, :i32)),
      gte: gte(col("n"), lit(3, :i32)),
      lt: lt(col("f"), lit(:infinity, :f64)),
      lte: lte(col("f"), lit(-0.0, :f64)),
      add: add(col("n"), lit(1, :i32)),
      subtract: subtract(col("n"), col("d")),
      multiply: multiply(col("d"), lit(2, :i32)),
      divide: divide(col("n"), col("d")),
      float_divide: float_divide(col("n"), 4),
      and: all_of(col("b"), is_valid(col("n"))),
      or: any_of(col("b"), is_null(col("s"))),
      negate: negate(col("b")),
      in_set: in_set(col("d"), [1, 3], :i32),
      cast: cast(col("d"), :i64),
      if_else: if_else(col("b"), col("n"), lit(nil, {:nullable, :i32})),
      coalesce: coalesce(col("s"), lit("none", :utf8)),
      like: like(col("s"), "a%"),
      ilike: ilike(col("s"), "A%"),
      strpos: strpos(col("s"), "a"),
      lower: lower(col("s")),
      byte_length: byte_length(col("s")),
      list_length: list_length(col("l")),
      list_contains: list_contains(col("l"), lit(1, :i64)),
      is_nan: is_nan(col("f")),
      nan_literal: eq(col("f"), lit(:nan, :f64))
    ]
  end

  test "H5 every AST variant round-trips through the portable JSON form", %{array: array} do
    for {name, expr} <- variants() do
      json = expr |> to_portable() |> Jason.encode!()
      assert {:ok, decoded} = from_portable(Jason.decode!(json)), "#{name}"
      assert decoded.ast == expr.ast, "#{name}"
      assert values(array, decoded) == values(array, expr), "#{name}"
    end

    literals = [
      {nil, {:nullable, :i64}},
      {true, :bool},
      {"név", :utf8},
      {<<0, 255, 1>>, :binary},
      {18_446_744_073_709_551_615, :u64},
      {-0.0, :f64},
      {:neg_infinity, :f32},
      {12_345, {:decimal, 12, 2}},
      {1_700_000_000_000_000, {:timestamp, :us, "UTC"}},
      {19_000, {:date, :days}},
      {[1, nil, 3], {:list, {:nullable, :i32}}},
      {%{"x" => 1.5, "y" => nil}, {:struct, [{"x", :f64}, {"y", {:nullable, :utf8}}]}},
      {[7, 8], {:fixed_size_list, :u8, 2}},
      {5, {:extension, "acme.id", <<1, 2>>, :i64}}
    ]

    for {value, dtype} <- literals do
      expr = lit(value, dtype)
      json = expr |> to_portable() |> Jason.encode!()
      assert {:ok, %{ast: {:literal, decoded, ^dtype}}} = from_portable(Jason.decode!(json))

      if is_float(value),
        do: assert(<<decoded::float>> == <<value::float>>),
        else: assert(decoded == value)
    end
  end

  test "H5 the portable form rejects unknown versions, operators and invalid paths" do
    node = fn expr -> %{"version" => 1, "expr" => expr} end
    path = fn fields -> %{"op" => "path", "fields" => fields} end

    cases = [
      {%{"version" => 2, "expr" => path.(["a"])}, :unsupported_version},
      {%{"expr" => path.(["a"])}, :missing_version},
      {node.(%{"op" => "explode", "args" => []}), :unknown_op},
      {node.(%{"op" => "eq", "args" => [path.(["a"])]}), :arity},
      {node.(path.([])), :invalid_path},
      {node.(path.([1])), :invalid_path},
      {node.(path.([<<0xFF>>])), :invalid_path},
      {node.(path.([String.duplicate("x", 4_097)])), :invalid_path},
      {node.(%{"op" => "literal", "dtype" => "i128", "value" => 1}), :invalid_dtype},
      {node.(%{"op" => "literal", "dtype" => "utf8", "value" => 1}), :invalid_value},
      {node.(%{"op" => "upstream", "bytes" => "%%%"}), :invalid_value},
      {node.("root"), :invalid_node},
      {node.(Enum.reduce(1..40, path.(["b"]), &%{"op" => "negate", "args" => [&2], "n" => &1})),
       :depth},
      {node.(wide(path.(["b"]), 11)), :nodes}
    ]

    for {input, reason} <- cases do
      assert {:error, %Error{code: :invalid_expression, details: %{reason: ^reason}}} =
               from_portable(input),
             "#{reason}"
    end
  end

  # A balanced tree of 2^levels leaves: shallow but over the node cap at 11 levels.
  defp wide(leaf, 0), do: leaf

  defp wide(leaf, level),
    do: %{"op" => "or", "args" => [wide(leaf, level - 1), wide(leaf, level - 1)]}

  test "H5 upstream protobuf export and import preserve semantics", %{array: array, scope: scope} do
    # is_nan has no upstream serialized form in 0.97.0.
    assert {:error, %Error{code: :unsupported_operation}} = to_upstream(is_nan(col("f")), scope)

    for {name, expr} <- variants(), name != :is_nan do
      assert {:ok, bytes} = to_upstream(expr, scope), "#{name}"
      assert values(array, from_upstream(bytes)) == values(array, expr), "#{name}"
    end

    # An imported division keeps the zero-divisor classification.
    {:ok, bytes} = to_upstream(divide(col("n"), subtract(col("d"), col("d"))), scope)

    assert {:error, %Error{code: :division_by_zero}} =
             with({:ok, r} <- Array.evaluate(array, from_upstream(bytes)), do: Array.to_list(r))

    assert {:error, %Error{code: :type_mismatch}} = to_upstream(add(col("n"), col("s")), scope)
    assert {:error, %Error{code: :invalid_expression}} = to_upstream(col("missing"), scope)

    # Field 1 (id) names an unregistered function: rejected, never a foreign placeholder.
    assert {:error, %Error{code: :unsupported_operation}} =
             Array.evaluate(array, from_upstream(<<10, 7, "acme.fn">>))

    assert {:error, %Error{code: :invalid_expression}} =
             Array.evaluate(array, from_upstream(<<0xFF, 0xFF, 0xFF>>))

    assert {:error, %Error{code: :resource_limit}} =
             Array.evaluate(array, from_upstream(:binary.copy(<<0>>, 1_048_577)))

    # Imported trees share the node budget.
    {:ok, deep} =
      to_upstream(Enum.reduce(1..30, col("b"), fn _, acc -> negate(acc) end), scope)

    assert {:ok, _} = Array.evaluate(array, from_upstream(deep))
    big = Enum.reduce(1..600, col("b"), fn _, acc -> any_of(acc, col("b")) end)
    assert {:error, %Error{code: :resource_limit}} = Array.evaluate(array, big)
  end

  @tag :interop
  test "H5 upstream expressions exchange with Python in both directions", %{
    path: path,
    scope: scope
  } do
    python = System.get_env("VORTEX_PYTHON") || flunk("set VORTEX_PYTHON")

    script = """
    import sys, json, vortex, vortex.expr as ve
    path, mode = sys.argv[1], sys.argv[2]
    if mode == "produce":
        i32 = vortex.int_(32)
        e = (ve.column("n") > ve.literal(i32, 100)) & (ve.column("d") == ve.literal(i32, 3))
        sys.stdout.buffer.write(e.serialize())
    else:
        e = ve.deserialize(sys.stdin.buffer.read())
        ids = []
        for batch in vortex.open(path).scan(["id"], expr=e):
            ids += batch.to_arrow_array().field("id").to_pylist()
        print(json.dumps(ids))
    """

    filtered = fn expr ->
      Vortex.with_file!(path, fn file ->
        file
        |> Vortex.scan()
        |> Vortex.select([alias_as(col("id"), "id")])
        |> Vortex.filter(expr)
        |> Vortex.collect!()
        |> Array.child!("id")
        |> Array.to_list!()
      end)
    end

    # Python producer, Elixir consumer.
    {bytes, 0} = System.cmd(python, ["-I", "-c", script, path, "produce"])
    imported = filtered.(from_upstream(bytes))
    assert imported == filtered.(all_of(gt(col("n"), lit(100, :i32)), eq(col("d"), lit(3, :i32))))
    assert imported != []

    # Elixir producer, Python consumer.
    port_consume = fn expr ->
      {:ok, bytes} = to_upstream(expr, scope)
      input = Path.join(Path.dirname(path), "expr-#{System.unique_integer([:positive])}.pb")
      File.write!(input, bytes)

      {out, 0} =
        System.cmd("sh", [
          "-c",
          "\"$0\" -I -c \"$1\" \"$2\" consume < \"$3\"",
          python,
          script,
          path,
          input
        ])

      Jason.decode!(out)
    end

    for expr <- [
          all_of(starts_with(col("s"), "a"), gt(col("n"), lit(0, :i32))),
          any_of(list_contains(col("l"), lit(2, :i64)), is_null(col("f"))),
          eq(if_else(col("b"), col("d"), lit(0, :i32)), lit(2, :i32)),
          gt(coalesce(col("n"), lit(500, :i32)), lit(400, :i32))
        ] do
      expected = filtered.(expr)
      assert port_consume.(expr) == expected
      assert expected != []
    end
  end

  defp values(array, expr) do
    case Array.evaluate(array, expr) do
      {:ok, result} -> Array.to_list(result)
      error -> error
    end
  end
end
