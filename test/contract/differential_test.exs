defmodule Vortex.DifferentialTest do
  # The same rows, divided over files in different ways, must give the same answers, and those of a
  # reference that is written here in plain Elixir. It adds integers and fractions without a
  # limit, so that it is right about what overflows and about how far floats are off.
  use ExUnit.Case, async: true

  require Vortex
  alias Vortex.{Array, Dataset, Error}

  @moduletag timeout: 300_000
  @rows 420

  @integers [i8: 8, i16: 16, i32: 32, i64: 64]
  @unsigned [u8: 8, u16: 16, u32: 32, u64: 64]
  @schema [id: :i64] ++
            for({name, _} <- @integers ++ @unsigned, do: {name, {:nullable, name}}) ++
            [
              f32: {:nullable, :f32},
              f64: {:nullable, :f64},
              cancel: {:nullable, :f64},
              special: {:nullable, :f64},
              money: {:nullable, {:decimal, 12, 2}},
              wide: {:nullable, {:decimal, 38, 10}},
              flag: {:nullable, :bool},
              text: {:nullable, :utf8},
              bytes: {:nullable, :binary},
              day: {:nullable, {:date, :days}},
              at: {:nullable, {:timestamp, :us, "UTC"}},
              none: {:nullable, :i32},
              key: {:nullable, :utf8},
              few: :i8,
              nested: {:nullable, {:struct, [{"n", {:nullable, :i32}}, {"tags", {:list, :utf8}}]}}
            ]
  @numbers Keyword.keys(@integers ++ @unsigned) ++
             [:f32, :f64, :cancel, :special, :money, :wide, :flag, :none]
  @ordered @numbers ++ [:text, :bytes, :day, :at]
  @floats [:f32, :f64, :cancel, :special]

  setup_all do
    :rand.seed(:exsss, {26, 12, 22})
    rows = for id <- 0..(@rows - 1), do: row(id)
    name = "vortex-differential-#{Base.encode16(:crypto.strong_rand_bytes(6))}"
    dir = Path.join(System.tmp_dir!(), name)
    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    %{rows: rows, dir: dir, sources: sources(rows, dir)}
  end

  defp row(id) do
    integers =
      for {name, bits} <- @integers do
        half = Integer.pow(2, bits - 1)
        extremes = %{3 => half - 1, 4 => -half, 5 => half - 1, 6 => -half}
        {name, extremes[id] || some(fn -> :rand.uniform(200) - 100 end)}
      end

    unsigned =
      for {name, bits} <- @unsigned do
        # A single largest u64, since a second would not fit in the sum.
        extremes = %{3 => Integer.pow(2, bits) - 1 - if(name == :u64, do: 200 * @rows, else: 0)}
        {name, extremes[id] || some(fn -> :rand.uniform(200) end)}
      end

    rest = %{
      id: id,
      f32: some(fn -> (:rand.uniform(2_000) - 1_000) / 8 end),
      f64: some(fn -> :rand.normal() * 1.0e3 end),
      cancel: some(fn -> Enum.random([1.0e16, -1.0e16, 1.0, 0.1, -3.7]) end),
      special: some(fn -> Enum.random([:nan, :infinity, 0.0, -0.0, 1.5, -2.5]) end),
      money: some(fn -> decimal(:rand.uniform(2_000_000) - 1_000_000, 2) end),
      wide:
        some(fn ->
          decimal(:rand.uniform(Integer.pow(10, 36)) - div(Integer.pow(10, 36), 2), 10)
        end),
      flag: some(fn -> :rand.uniform(2) == 1 end),
      text: some(fn -> Enum.random(["", "é", "é", "日本", "👩‍👩‍👧", "a", "Z"]) <> digits() end),
      bytes: some(fn -> :rand.bytes(:rand.uniform(20) - 1) end),
      day: some(fn -> Date.add(~D[1970-01-01], :rand.uniform(40_000) - 20_000) end),
      at:
        some(fn ->
          DateTime.from_unix!(
            :rand.uniform(4_000_000_000_000_000) - 2_000_000_000_000_000,
            :microsecond
          )
        end),
      none: nil,
      key: some(fn -> Enum.random(["eu", "us", "東京", "a long key that is stored apart", ""]) end),
      few: :rand.uniform(3),
      nested:
        some(fn ->
          %{
            "n" => some(fn -> :rand.uniform(9) end),
            "tags" => List.duplicate("t", :rand.uniform(4) - 1)
          }
        end)
    }

    Map.merge(rest, Map.new(integers ++ unsigned))
  end

  defp some(value), do: if(:rand.uniform(7) == 1, do: nil, else: value.())
  defp digits, do: String.duplicate("#{:rand.uniform(40)}", :rand.uniform(9) - 1)

  # Not `Decimal.new/1`, whose operations round to the context of the process.
  defp decimal(unscaled, scale),
    do: %Decimal{sign: if(unscaled < 0, do: -1, else: 1), coef: abs(unscaled), exp: -scale}

  # The ways to divide the rows. Each gives the sizes of the files.
  @layouts [
    one: [@rows],
    equal: List.duplicate(60, 7),
    uneven: [1, 200, 3, 100, 50, 66],
    with_empty: [0, 210, 0, 0, 210, 0],
    skewed: [1, 1, 1, 1, @rows - 8, 1, 1, 1, 1],
    many: List.duplicate(12, 35)
  ]

  defp sources(rows, dir) do
    plain =
      for {name, sizes} <- @layouts do
        folder = Path.join(dir, "#{name}")
        for {part, index} <- split(rows, sizes), do: write(folder, index, part, @schema)
        {name, Dataset.open!(folder, concurrency: 5), rows}
      end

    # Files in folders that carry a column of their own.
    for {part, index} <- split(rows, List.duplicate(105, 4)),
        do: write(Path.join(dir, "folders/part=#{index}"), index, part, @schema)

    folders = {:folders, Dataset.open!(Path.join(dir, "folders")), rows}

    # Every second file lacks most columns, which then count as null.
    kept = [:id, :few]

    lacking =
      for {part, index} <- split(rows, List.duplicate(70, 6)) do
        lacks? = rem(index, 2) == 1
        schema = if lacks?, do: Keyword.take(@schema, kept), else: @schema
        write(Path.join(dir, "lacking"), index, part, schema)

        if lacks?,
          do: Enum.map(part, &Map.new(&1, fn {k, v} -> {k, if(k in kept, do: v)} end)),
          else: part
      end

    missing = Dataset.open!(Path.join(dir, "lacking"), missing: nil)
    file = Vortex.open!(Path.join(dir, "one/0000.vortex"))
    [{:file, file, rows}, {:lacking, missing, Enum.concat(lacking)}, folders | plain]
  end

  defp split(rows, sizes) do
    {parts, []} = Enum.map_reduce(sizes, rows, &Enum.split(&2, &1))
    Enum.with_index(parts)
  end

  defp write(folder, index, rows, schema) do
    File.mkdir_p!(folder)
    name = String.pad_leading("#{index}", 4, "0") <> ".vortex"
    rows = Enum.map(rows, &Map.take(&1, Keyword.keys(schema)))
    array = Array.from_rows!(rows, schema: schema)
    Vortex.write!(Path.join(folder, name), array, schema: schema, durability: :none)
  end

  ## Reference

  defp known(rows, column), do: for(%{^column => value} when value != nil <- rows, do: value)
  defp numbers(rows, column), do: rows |> known(column) |> Enum.reject(&(&1 == :nan))

  # Fractions as {numerator, denominator}, which add without rounding.
  defp ratio(true), do: {1, 1}
  defp ratio(false), do: {0, 1}
  defp ratio(value) when is_integer(value), do: {value, 1}
  defp ratio(value) when is_float(value), do: Float.ratio(value)
  defp ratio(%Decimal{sign: s, coef: c, exp: e}), do: {s * c, Integer.pow(10, -e)}

  defp plus({a, b}, {c, d}), do: reduce(a * d + c * b, b * d)
  defp times({a, b}, {c, d}), do: reduce(a * c, b * d)
  defp reduce(a, b), do: Integer.gcd(a, b) |> then(&{div(a, &1), div(b, &1)})
  defp total(values), do: values |> Enum.map(&ratio/1) |> Enum.reduce({0, 1}, &plus/2)
  defp to_float({a, b}), do: a / b

  defp sum(rows, column) do
    values = numbers(rows, column)
    infinite = Enum.filter(values, &is_atom_infinity/1) |> Enum.uniq()

    cond do
      values == [] -> nil
      match?([_, _], infinite) -> :nan
      infinite != [] -> hd(infinite)
      true -> {:exact, total(values)}
    end
  end

  defp is_atom_infinity(value), do: value in [:infinity, :neg_infinity]

  defp range(column) when column in [:u8, :u16, :u32, :u64, :flag],
    do: 0..18_446_744_073_709_551_615

  defp range(_), do: -9_223_372_036_854_775_808..9_223_372_036_854_775_807

  # Nothing may be lost from integers and decimals. A float may be off by the rounding of the
  # sum of all sizes, and compensated sums by that of the result alone.
  defp assert_sum(actual, rows, column, tight?, context) do
    case {sum(rows, column), actual} do
      {{:exact, exact}, {:ok, actual}} when column in @floats ->
        sizes = rows |> numbers(column) |> Enum.map(&abs/1) |> total() |> to_float()
        exact = to_float(exact)
        slack = if tight?, do: 4 * abs(exact) + 1.0e-10, else: sizes * 20
        assert abs(actual - exact) <= slack * 2.3e-16, "#{context}: #{actual} is not #{exact}"

      {{:exact, exact}, actual} when column in [:money, :wide] ->
        assert {:ok, %Decimal{} = actual} = actual, context
        assert ratio(actual) |> then(fn {a, b} -> reduce(a, b) end) == exact, context

      {{:exact, {exact, 1}}, actual} ->
        if exact in range(column),
          do: assert(actual == {:ok, exact}, context),
          else: assert({:error, %Error{code: :overflow}} = actual, context)

      {expected, actual} ->
        assert actual == {:ok, expected}, context
    end
  end

  # `compare` gives an order to all values of a column.
  defp place(nil), do: nil
  defp place(:neg_infinity), do: {0, 0}
  defp place(:infinity), do: {2, 0}
  defp place(:nan), do: {3, 0}
  defp place(number) when is_number(number), do: {1, number}
  defp place(%Decimal{sign: s, coef: c}), do: {1, s * c}
  defp place(%Date{} = date), do: Date.to_gregorian_days(date)
  defp place(%DateTime{} = at), do: DateTime.to_unix(at, :microsecond)
  defp place(other), do: other

  defp extreme(rows, column, pick) do
    case numbers(rows, column) do
      [] -> nil
      values -> values |> Enum.map(&place/1) |> pick.()
    end
  end

  # Zeros of both signs are one value, and so are all NaNs.
  defp distinct(rows, column),
    do: rows |> known(column) |> Enum.uniq_by(&if(&1 == 0, do: 0, else: &1)) |> length()

  defp quantile(rows, column, share) do
    case rows |> numbers(column) |> Enum.map(&(&1 |> ratio() |> to_float())) |> Enum.sort() do
      [] ->
        nil

      values ->
        position = share * (length(values) - 1)
        low = Enum.at(values, floor(position))
        high = Enum.at(values, ceil(position))
        low + (high - low) * (position - floor(position))
    end
  end

  defp variance(rows, column) do
    values = numbers(rows, column)
    count = length(values)

    if count > 1 do
      {a, b} = total(values)
      squares = Enum.reduce(values, {0, 1}, &plus(times(ratio(&1), ratio(&1)), &2))
      to_float(times(plus(squares, {-a * a, b * b * count}), {1, count - 1}))
    end
  end

  defp assert_near(nil, expected, _tolerance, context), do: assert(expected == nil, context)

  defp assert_near(actual, expected, tolerance, context) do
    assert expected != nil, context
    slack = tolerance * max(abs(expected), 1.0e-300)
    assert abs(actual - expected) <= slack, "#{context}: #{actual} is not #{expected}"
  end

  ## Tests

  test "aggregates agree in every layout", %{sources: sources} do
    for {layout, source, rows} <- sources do
      assert Vortex.count!(source) == length(rows)

      for column <- @ordered do
        assert_aggregates(source, rows, column, "#{column} in #{layout}")
      end
    end
  end

  test "aggregates agree for every edition and compression", %{rows: rows, dir: dir} do
    %{editions: editions, compression: presets} = Vortex.Writer.options()
    array = Array.from_rows!(rows, schema: @schema)

    # The first and the last edition with every preset, and the others with the default.
    combinations =
      for(
        edition <- [hd(editions), List.last(editions)],
        preset <- presets,
        do: {edition, preset}
      ) ++
        for edition <- editions, do: {edition, :default}

    for {edition, preset} <- Enum.uniq(combinations) do
      path = Path.join(dir, "#{edition}-#{preset}.vortex")
      opts = [schema: @schema, edition: edition, compression: preset, chunk_rows: 128]

      Vortex.write!(path, array, opts)

      file = Vortex.open!(path)

      for column <- [:i64, :u64, :f64, :special, :wide, :text, :at],
          do: assert_aggregates(file, rows, column, "#{column} with #{preset} in #{edition}")
    end
  end

  test "days in a zone with daylight saving agree", %{sources: sources} do
    # Offsets of Europe/Paris since 1996: two hours from the last Sunday of March to that of
    # October, both at 01:00 UTC, and one hour otherwise.
    day = fn at ->
      change = fn month ->
        last = Date.new!(at.year, month, 31)
        sunday = Date.add(last, -rem(Date.day_of_week(last), 7))
        DateTime.new!(sunday, ~T[01:00:00])
      end

      summer? =
        DateTime.compare(at, change.(3)) != :lt and DateTime.compare(at, change.(10)) == :lt

      at |> DateTime.add(if(summer?, do: 2, else: 1), :hour) |> DateTime.to_date()
    end

    for {layout, source, rows} <- sources do
      since = ~U[1996-01-01 00:00:00.000000Z]

      groups =
        source
        |> Vortex.filter(Vortex.expr(at >= ^since))
        |> Vortex.group_by!([day: Vortex.expr(date(convert_time_zone(at, "Europe/Paris")))],
          n: :count
        )
        |> Array.to_columns!()

      days = for %{at: %{} = at} <- rows, DateTime.compare(at, since) != :lt, do: day.(at)
      assert Map.new(Enum.zip(groups["day"], groups["n"])) == Enum.frequencies(days), "#{layout}"
    end
  end

  defp assert_aggregates(source, rows, column, context) do
    aggregates = [
      known: {:count, column},
      nulls: {:null_count, column},
      distinct: {:count_distinct, column},
      low: {:min, column},
      high: {:max, column},
      first: {:first, column},
      last: {:last, column},
      matching: {:count, column, where: Vortex.expr(few == 2)}
    ]

    result = Vortex.aggregate!(source, aggregates)
    known = known(rows, column)
    assert result.known == length(known), context
    assert result.nulls == length(rows) - length(known), context
    assert result.distinct == distinct(rows, column), context
    assert result.first == List.first(known), context
    assert result.last == List.last(known), context
    assert result.matching == rows |> Enum.filter(&(&1.few == 2)) |> known(column) |> length()

    for {pick, name, alone} <- [
          {&Enum.min/1, :low, Vortex.min(source, column)},
          {&Enum.max/1, :high, Vortex.max(source, column)}
        ] do
      expected = extreme(rows, column, pick)
      assert place(result[name]) == expected, "#{name} of #{context}"
      assert {:ok, value} = alone
      assert place(value) == expected, "#{name} of #{context}, alone"
    end

    if column in @numbers do
      assert_sum(Vortex.sum(source, column), rows, column, false, "sum of #{context}")
      total = with {:ok, %{t: t}} <- Vortex.aggregate(source, t: {:sum, column}), do: {:ok, t}
      assert_sum(total, rows, column, true, "aggregated sum of #{context}")
    end

    if column in (@numbers -- [:special]), do: assert_statistics(source, rows, column, context)
  end

  defp assert_statistics(source, rows, column, context) do
    result =
      Vortex.aggregate!(source,
        mean: {:mean, column},
        median: {:median, column},
        high: {:quantile, column, 0.95},
        variance: {:variance, column},
        deviation: {:stddev, column}
      )

    values = numbers(rows, column)
    mean = if values != [], do: to_float(times(total(values), {1, length(values)}))
    # Integers up to 2^64 become floats before they are averaged or squared.
    assert_near(result.mean, mean, 1.0e-12, "mean of #{context}")
    assert_near(result.median, quantile(rows, column, 0.5), 1.0e-12, "median of #{context}")
    assert_near(result.high, quantile(rows, column, 0.95), 1.0e-12, "quantile of #{context}")
    variance = variance(rows, column)
    assert_near(result.variance, variance, 1.0e-9, "variance of #{context}")

    assert_near(
      result.deviation,
      variance && :math.sqrt(variance),
      1.0e-9,
      "stddev of #{context}"
    )
  end

  test "groups agree in every layout", %{sources: sources} do
    for {layout, source, rows} <- sources,
        keys <- [[:key], [:few, :flag], [:at], [:special], [:text, :day]] do
      groups =
        Vortex.group_by!(source, keys,
          n: :count,
          total: {:sum, :money},
          high: {:max, :i32},
          ids: {:count_distinct, :i8},
          mean: {:mean, :f64},
          median: {:median, :i16},
          words: {:last, :text},
          errors: {:sum, :u16, where: Vortex.expr(few > 1)}
        )

      zero = fn value -> if value == 0, do: 0, else: value end
      key_of = fn row -> Enum.map(keys, &zero.(row[&1])) end
      expected = Enum.group_by(rows, key_of)
      order = rows |> Enum.map(key_of) |> Enum.uniq()
      actual = Array.to_rows!(groups)
      context = "by #{inspect(keys)} in #{layout}"

      # In the order in which the groups first appear in the files.
      assert Enum.map(actual, fn row -> Enum.map(keys, &zero.(row["#{&1}"])) end) == order,
             context

      for {row, key} <- Enum.zip(actual, order) do
        rows = expected[key]
        assert row["n"] == length(rows), context
        assert_sum({:ok, row["total"]}, rows, :money, true, context)
        assert row["high"] == rows |> known(:i32) |> Enum.max(fn -> nil end), context
        assert row["ids"] == distinct(rows, :i8), context
        assert row["words"] == rows |> known(:text) |> List.last(), context
        assert_near(row["median"], quantile(rows, :i16, 0.5), 1.0e-12, context)
        values = numbers(rows, :f64)
        sizes = values |> Enum.map(&abs/1) |> Enum.sum()
        mean = if values != [], do: to_float(times(total(values), {1, length(values)}))

        if mean,
          do: assert_in_delta(row["mean"], mean, sizes * 1.0e-15),
          else: refute(row["mean"])

        assert_sum({:ok, row["errors"]}, Enum.filter(rows, &(&1.few > 1)), :u16, true, context)
      end
    end
  end

  test "rows agree in every layout", %{sources: sources} do
    names = Enum.map(Keyword.keys(@schema), &to_string/1)

    for {layout, source, rows} <- sources do
      strings = Enum.map(rows, &Map.new(&1, fn {name, value} -> {"#{name}", value} end))
      all = Vortex.select(source, names)
      assert all |> Vortex.collect!() |> Array.to_rows!() == strings, "#{layout}"

      streamed = all |> Vortex.stream!(batch_size: 37) |> Enum.flat_map(&Array.to_rows!/1)
      assert streamed == strings, "streamed from #{layout}"

      pipeline =
        source
        |> Vortex.filter(Vortex.expr(few != 1 and i32 > -50))
        |> Vortex.limit(50)

      expected =
        rows |> Enum.filter(&(&1.few != 1 and &1.i32 != nil and &1.i32 > -50)) |> Enum.take(50)

      ids = Enum.map(expected, & &1.id)

      assert pipeline |> Vortex.select(["id"]) |> Vortex.collect!() |> Array.to_columns!() == %{
               "id" => ids
             }

      assert Vortex.count!(pipeline) == length(ids)
      assert_sum(Vortex.sum(pipeline, :money), expected, :money, true, "limited #{layout}")

      sorted =
        all |> Vortex.collect!() |> Array.sort!(desc: :day, asc: :text) |> Array.to_columns!()

      best = source |> Vortex.top!(30, desc: :day, asc: :text) |> Array.to_columns!()
      assert best["id"] == Enum.take(sorted["id"], 30), "#{layout}"
      assert sorted["id"] == Enum.map(sorted(rows), & &1.id), "#{layout}"
    end
  end

  defp sorted(rows) do
    Enum.sort_by(rows, fn row ->
      day = if row.day, do: {0, -place(row.day)}, else: {1, 0}
      text = if row.text, do: {0, row.text}, else: {1, 0}
      {day, text, row.id}
    end)
  end
end
