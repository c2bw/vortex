defmodule Vortex.APITest do
  use ExUnit.Case, async: true

  require Vortex
  import Vortex.Expr
  alias Vortex.{Array, Dataset, Error}

  @moduletag :tmp_dir

  @rows [
    %{id: 1, status: 200, name: "ada", ms: 1500, day: ~D[2026-01-01]},
    %{id: 2, status: 500, name: nil, ms: 250, day: ~D[2026-01-02]},
    %{id: 3, status: nil, name: "x%y", ms: 0, day: ~D[2026-01-03]},
    %{id: 4, status: 503, name: "bob", ms: 40, day: ~D[2026-01-04]}
  ]

  setup %{tmp_dir: dir} do
    path = Path.join(dir, "events.vortex")
    :ok = Vortex.write(path, @rows)
    %{path: path}
  end

  defp ids(source, opts), do: source |> Vortex.read!(opts) |> Array.to_columns!() |> Map.get("id")

  describe "expr" do
    test "matches the function form" do
      minimum = 500
      part = Vortex.expr(ms > 0)

      for {short, long} <- [
            {Vortex.expr(status >= 500), gte(col("status"), 500)},
            {Vortex.expr(status >= ^minimum and not is_nil(name)),
             all_of(gte(col("status"), 500), negate(is_null(col("name"))))},
            {Vortex.expr(^part or id == 3), any_of(gt(col("ms"), 0), eq(col("id"), 3))},
            {Vortex.expr(name == nil), is_null(col("name"))},
            {Vortex.expr(nil != name), is_valid(col("name"))},
            {Vortex.expr(id in [1, ^minimum]), in_set(col("id"), [1, 500])},
            {Vortex.expr(id not in [1]), negate(in_set(col("id"), [1]))},
            {Vortex.expr(id in 1..3), between(col("id"), 1, 3)},
            {Vortex.expr(id in ^(1..3)), between(col("id"), 1, 3)},
            {Vortex.expr(id in ^[]), lit(false, :bool)},
            {Vortex.expr(ms / 1000 + 1.5), add(float_divide(col("ms"), 1000), 1.5)},
            {Vortex.expr(div(ms, 10) * -2), multiply(divide(col("ms"), 10), -2)},
            {Vortex.expr(-ms), subtract(0, col("ms"))},
            {Vortex.expr(a.b.c == 1), eq(path(["a", "b", "c"]), 1)},
            {Vortex.expr(col("odd name") == "x"), eq(col("odd name"), "x")},
            {Vortex.expr(day > ~D[2026-01-01]), gt(col("day"), ~D[2026-01-01])},
            {Vortex.expr(starts_with(lower(name), "a")), starts_with(lower(col("name")), "a")},
            {Vortex.expr(cast(id, :f64) > 0.5), gt(cast(col("id"), :f64), 0.5)},
            {Vortex.expr(cast(d, {:decimal, 9, 2})), cast(col("d"), {:decimal, 9, 2})},
            {Vortex.expr(if_else(status > 1, "a", name)),
             if_else(gt(col("status"), 1), "a", col("name"))}
          ] do
        assert short == long
      end
    end

    test "rejects what it does not support when compiling" do
      for {code, message} <- [
            {"status >= String.length(x)", ~r/\^\(String.length\(x\)\)/},
            {"starts_with(name, prefix)", ~r/\^\(prefix\)/},
            {"\"y\" <> \"x\"", ~r/needs a field/},
            {"name ++ \"x\"", ~r/not supported/},
            {"round(x, 1, 2)", ~r/not supported/},
            {"foo(name)", ~r/not supported/},
            {"1 == 2", ~r/needs a field/},
            {"true and x", ~r/two conditions/}
          ] do
        assert_raise CompileError, message, fn ->
          Code.eval_string("require Vortex; Vortex.expr(#{code})")
        end
      end
    end
  end

  test "read selects columns, rows and a limit", %{path: path} do
    assert ids(path, []) == [1, 2, 3, 4]
    assert ids(path, where: Vortex.expr(status >= 500)) == [2, 4]
    assert ids(path, where: Vortex.expr(status >= 500), limit: 1) == [2]
    assert ids(path, where: Vortex.expr(contains(name, "%"))) == [3]

    read = Vortex.read!(path, columns: [:id, s: Vortex.expr(ms / 1000)], limit: 2)
    assert Array.to_rows!(read) == [%{"id" => 1, "s" => 1.5}, %{"id" => 2, "s" => 0.25}]

    Vortex.with_file!(path, fn file ->
      assert ids(file, where: Vortex.expr(id == 4)) == [4]
      assert ids(Vortex.filter(file, Vortex.expr(id > 1)), limit: 1) == [2]
      assert Vortex.count!(file) == 4
      assert Vortex.max!(file, :day) == ~D[2026-01-04]
      assert Vortex.sum!(file, Vortex.expr(ms / 1000)) == 1.79
      assert file |> Vortex.stream!() |> Enum.map(&Array.length/1) == [4]
      assert file |> Vortex.take!([3, 0]) |> Array.child!(:id) |> Array.to_list!() == [4, 1]
      assert file |> Vortex.slice!(1, 2) |> Array.length() == 2
    end)

    assert_raise ArgumentError, ~r/unknown keys/, fn -> Vortex.read(path, colums: [:id]) end
    assert_raise ArgumentError, ~r/Vortex.read/, fn -> Vortex.scan(path) end
    assert_raise ArgumentError, ~r/Vortex.expr/, fn -> Vortex.read(path, where: true) end
  end

  test "integers convert to floats and divide like Elixir", %{path: path} do
    for dtype <- [:i8, :i16, :i32, :i64, :u8, :u16, :u32, :u64] do
      array = Array.from_list!([0, 7, nil, 100], dtype: {:nullable, dtype})

      for array <- [array, Array.compress!(array)] do
        assert array |> Array.cast!(:f64) |> Array.to_list!() == [0.0, 7.0, nil, 100.0]
        divided = Array.evaluate!(array, float_divide(root(), 8))
        assert Array.to_list!(divided) == [0.0, 7 / 8, nil, 12.5]
      end
    end

    big = 9_007_199_254_740_993
    assert [big] |> Array.from_list!() |> Array.cast!(:f64) |> Array.to_list!() == [big / 1]

    evaluate = &(Array.from_list!([1, -1, 0]) |> Array.evaluate!(&1) |> Array.to_list!())
    assert evaluate.(float_divide(root(), 0)) == [:infinity, :neg_infinity, :nan]
    floats = Array.from_list!([5.0, 1.0])
    assert floats |> Array.evaluate!(divide(root(), 2)) |> Array.to_list!() == [2.5, 0.5]

    assert ids(path, where: Vortex.expr(ms / 1000 >= 0.25)) == [1, 2]

    assert {:error, %Error{message: message}} = Vortex.read(path, where: Vortex.expr(ms > 1.5))
    assert message =~ "cast the column to :f64"
  end

  test "write accepts tables, queries and batches", %{path: path, tmp_dir: dir} do
    expected = path |> Vortex.read!() |> Array.to_rows!()
    out = Path.join(dir, "out.vortex")
    columns = for {name, _} <- hd(@rows), do: {name, Enum.map(@rows, & &1[name])}
    schema = Vortex.with_file!(path, &Vortex.schema/1)
    file = Vortex.open!(path)

    for data <- [
          Array.from_rows!(@rows),
          @rows,
          columns,
          Map.new(columns),
          file,
          Vortex.scan(file),
          Dataset.open!([path]),
          [Array.from_rows!(@rows)],
          Vortex.stream!(file, batch_size: 3),
          Stream.map([@rows], & &1),
          [columns]
        ] do
      assert :ok = Vortex.write(out, data, overwrite: true)
      assert out |> Vortex.read!() |> Array.to_rows!() == expected
    end

    # A batch need not repeat the schema that a nullable column requires.
    assert :ok =
             Vortex.write(out, Stream.chunk_every(@rows, 1), overwrite: true, schema: schema)

    assert out |> Vortex.read!() |> Array.to_rows!() == expected

    # An empty result keeps its schema.
    none = Vortex.filter(file, Vortex.expr(id > 100))
    assert :ok = Vortex.write(out, none, overwrite: true)
    assert Vortex.with_file!(out, &{Vortex.row_count(&1), Vortex.schema(&1)}) == {0, schema}
    assert :ok = Vortex.write(out, [], overwrite: true, schema: [id: :u64])
    assert Vortex.with_file!(out, &Vortex.schema/1) == [{"id", :u64}]

    before = File.read!(out)

    for {data, opts, message} <- [
          {[], [], ~r/pass :schema/},
          {[[%{id: 1}], [%{id: "a"}]], [], ~r/field "id", row 0/},
          {[[%{id: 1}], [%{other: 1}]], [], ~r/"id"/},
          {Array.from_columns!(id: [1]), [schema: [id: :u8]], ~r/:u8 becomes :i64/},
          {Vortex.select(file, [:nope]), [], ~r/no field "nope"/}
        ] do
      assert {:error, %Error{message: text}} =
               Vortex.write(out, data, [overwrite: true] ++ opts)

      assert text =~ message
      assert File.read!(out) == before
    end

    assert_raise ArgumentError, ~r/a batch is an array/, fn ->
      Vortex.write(out, Stream.map([1], & &1), overwrite: true)
    end

    assert {:error, %Error{code: :not_found, message: message}} =
             Vortex.write(Path.join(dir, "no/such.vortex"), id: [1])

    assert message =~ "destination folder"
    assert {:error, %Error{code: :already_exists}} = Vortex.write(out, id: [1])
  end

  test "large input is decoded in parts", %{tmp_dir: dir} do
    n = 900_000
    wide = for name <- ~w(a b c d e), do: {name, Enum.to_list(1..n)}
    array = Array.from_columns!([{"native", Array.from_list!(Enum.to_list(1..n))} | wide])
    assert Array.length(array) == n
    last = %{"a" => n, "b" => n, "c" => n, "d" => n, "e" => n, "native" => n}
    assert Array.at!(array, n - 1) == last
    path = Path.join(dir, "wide.vortex")
    assert :ok = Vortex.write(path, wide)
    assert Vortex.with_file!(path, &Vortex.sum!(&1, "e")) == div(n * (n + 1), 2)

    strings = List.duplicate(String.duplicate("x", 1_000_000), 80)
    assert strings |> Array.from_list!() |> Array.length() == 80

    # Slices of a table larger than the batch limit of `Vortex.Writer`.
    table = Array.concat!(List.duplicate(array, 3), max_rows: 3 * n, max_bytes: 1_000_000_000)
    assert Array.nbytes(table) > 64 * 1024 * 1024
    assert :ok = Vortex.write(path, table, overwrite: true, timeout: 120_000)

    assert :ok =
             Vortex.write(path, [table, Array.slice!(table, 0, 5)],
               overwrite: true,
               timeout: 120_000
             )

    assert Vortex.with_file!(path, &Vortex.row_count/1) == 3 * n + 5
    assert {:error, %Error{message: message}} = Vortex.Writer.write_stream(path <> "2", [table])
    assert message =~ "raise :max_batch_bytes"

    # One column that is too large for a single call.
    n = 4_300_000
    long = Array.from_list!(Enum.to_list(1..n))
    assert Array.length(long) == n
    assert Array.sum!(long) == div(n * (n + 1), 2)
    long = List.duplicate(1, n) ++ ["x"]

    assert {:error, %Error{details: %{row: ^n}}} = Array.from_list(long, dtype: :i64)

    n = 900_000
    bad = List.replace_at(wide, 4, {"e", List.duplicate(1, n - 1) ++ ["x"]})
    row = n - 1

    assert {:error, %Error{details: %{field: "e", row: ^row}}} =
             Array.from_columns(bad, schema: for({name, _} <- wide, do: {name, :i64}))
  end

  test "errors say what is wrong and what to do", %{path: path, tmp_dir: dir} do
    for {result, pattern} <- [
          {Array.from_columns(a: [1, "x"]), ~r/"a": it starts with integers but row 1 .*strings/},
          {Array.from_columns(a: [nil]), ~r/no values.*pass :schema/},
          {Array.from_columns(a: [[]]), ~r/its lists have no values.*pass :schema/},
          {Array.from_columns(a: [1, 2], b: [1]), ~r/"b": it has 1 rows but "a" has 2/},
          {Array.from_columns(a: 1), ~r/"a": it is not a column/},
          {Array.from_columns([{"a", [1]}, {:a, [1]}]), ~r/appears twice/},
          {Array.from_columns([a: [1]], schema: [b: :i64]), ~r/"b": it is in the schema but/},
          {Array.from_list([]), ~r/pass :dtype/},
          {Array.from_rows([%{a: 1}, %{b: 1}]), ~r/row 1 does not have the same keys/},
          {Array.to_rows(Array.from_list!([1])), ~r/single column; use to_list/},
          {Vortex.read(path, max_rows: 3), ~r/over max_rows: 3.*stream!/},
          {Vortex.read(path, max_bytes: 8), ~r/over max_bytes: 8/},
          {Vortex.read(path, max_rows: 1, where: Vortex.expr(id > 0)), ~r/max_rows: 1 or max_b/},
          {Array.to_rows(Array.from_rows!(@rows), max_rows: 2), ~r/over max_rows: 2/},
          {Vortex.read(dir), ~r/the path is a folder/},
          {Vortex.read("https://example.com/a.vortex"), ~r/Vortex.Storage/},
          {Array.cast(Array.from_list!([1.5]), :i64), ~r/from :f64 to :i64/}
        ] do
      assert {:error, %Error{message: message}} = result
      assert message =~ pattern
    end

    far = Array.from_list!([9_000_000_000_000_000], dtype: {:timestamp, :seconds, nil})
    assert {:error, %Error{message: message}} = Array.to_list(far)
    assert message =~ "structs: false"
    assert Array.to_list!(far, structs: false) == [9_000_000_000_000_000]
  end

  test "handles show their schema", %{path: path} do
    array = Array.from_columns!(id: 1..2)
    assert inspect(array) == ~s|#Vortex.Array<length: 2, schema: [{"id", :i64}]>|
    assert inspect(Array.child!(array, :id)) == "#Vortex.Array<length: 2, dtype: :i64>"
    file = Vortex.open!({:binary, Array.to_binary!(array)})
    assert inspect(file) == ~s|#Vortex.File<binary, rows: 2, schema: [{"id", :i64}]>|
    assert inspect(Dataset.open!([path])) =~ "#Vortex.Dataset<files: 1, schema: [{"
  end

  describe "datasets" do
    # The same rows as one file and as three, so that every query must agree.
    setup %{tmp_dir: dir} do
      rows =
        for i <- 1..30 do
          %{
            id: i,
            x: if(rem(i, 7) != 0, do: i / 4),
            n: if(i > 10, do: rem(i * 13, 17)),
            s: "row #{rem(i * 5, 30)}",
            d: Decimal.new(1, i, -2),
            day: Date.add(~D[2026-01-01], -i)
          }
        end

      schema = [
        id: :u32,
        x: {:nullable, :f64},
        n: {:nullable, :i64},
        s: :utf8,
        d: {:decimal, 9, 2},
        day: {:date, :days}
      ]

      one = Path.join(dir, "one.vortex")
      :ok = Vortex.write(one, rows, schema: schema)

      parts =
        for {part, i} <- rows |> Enum.chunk_every(10) |> Enum.with_index() do
          path = Path.join([dir, "part=#{i}", "a.vortex"])
          File.mkdir_p!(Path.dirname(path))
          :ok = Vortex.write(path, part, schema: schema)
          path
        end

      file = Vortex.open!(one)

      %{
        one: file,
        parts: parts,
        data: Dataset.open!(Path.join(dir, "part=*/*.vortex"), partition_columns: false)
      }
    end

    test "agree with one file holding the same rows", %{one: file, data: data, parts: parts} do
      assert Dataset.sources(data) == parts
      assert Vortex.schema(data) == Vortex.schema(file)

      queries = [
        & &1,
        &Vortex.filter(&1, Vortex.expr(n > 5)),
        &Vortex.filter(&1, Vortex.expr(id > 100)),
        &(&1 |> Vortex.filter(Vortex.expr(x > 1)) |> Vortex.limit(12)),
        &Vortex.limit(&1, 0),
        &Vortex.limit(&1, 10),
        &Vortex.limit(&1, 25)
      ]

      for query <- queries do
        [one, many] = [query.(file), query.(data)]
        expected = one |> Vortex.collect!() |> Array.to_rows!()
        assert many |> Vortex.collect!() |> Array.to_rows!() == expected

        streamed = many |> Vortex.stream!(batch_size: 4) |> Enum.flat_map(&Array.to_rows!/1)
        assert streamed == expected
        assert Vortex.count(many) == Vortex.count(one)

        for op <- [:sum, :min, :max], column <- [:id, :x, :n, :d] do
          assert apply(Vortex, op, [many, column]) == apply(Vortex, op, [one, column])
        end

        for op <- [:min, :max], column <- [:s, :day] do
          assert apply(Vortex, op, [many, column]) == apply(Vortex, op, [one, column])
        end
      end

      ipc = data |> Vortex.scan() |> Vortex.Arrow.to_ipc_stream!() |> Enum.join()
      assert ipc |> Vortex.Arrow.from_ipc_stream!() |> Array.length() == 30
    end

    test "apply budgets to the whole result", %{data: data} do
      assert {:error, %Error{code: :resource_limit, message: message}} =
               Vortex.collect(data, max_rows: 25)

      assert message =~ "max_rows: 25"
      assert {:ok, _} = Vortex.collect(data, max_rows: 30)
    end

    test "prune partitions and stop at the limit without opening more files", context do
      %{data: data, parts: [first | rest], tmp_dir: dir} = context
      Enum.each(rest, &File.write!(&1, "broken"))
      assert data |> Vortex.limit(10) |> Vortex.stream!() |> Enum.count() == 1
      assert Vortex.count!(Vortex.limit(data, 10)) == 10
      assert {:error, %Error{code: :invalid_format}} = Vortex.count(data)

      pruned = Dataset.open!(Path.join(dir, "part=*/*.vortex"), partitions: [part: 0])
      assert Dataset.sources(pruned) == [first]
      assert {:error, %Error{code: :not_found}} = Dataset.open(Path.join(dir, "none*"))

      assert_raise ArgumentError, ~r/single file/, fn -> Vortex.row_range(data, 0, 1) end
      assert_raise ArgumentError, ~r/single file/, fn -> Vortex.prepare(data) end
      assert_raise ArgumentError, ~r/single file/, fn -> Vortex.Scan.cursor(Vortex.scan(data)) end
    end
  end
end
