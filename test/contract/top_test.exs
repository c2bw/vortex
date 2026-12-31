defmodule Vortex.TopTest do
  # Not async: one test measures the native memory of the whole VM.
  use ExUnit.Case, async: false

  require Vortex
  alias Vortex.{Array, Dataset, Error, Runtime}

  @moduletag :tmp_dir

  @schema [
    row: :i64,
    key: {:nullable, :i32},
    text: {:nullable, :utf8},
    share: {:nullable, :f64},
    few: :i8
  ]

  # Rows in `files` files. `row` numbers them in reading order, so it shows which of several
  # equal rows was kept.
  defp rows(count) do
    for row <- 0..(count - 1)//1 do
      %{
        row: row,
        key: some(fn -> :rand.uniform(200) - 100 end),
        # Short ones are stored inside their view and long ones outside.
        text: some(fn -> String.duplicate("é", :rand.uniform(12)) <> "#{:rand.uniform(30)}" end),
        share:
          some(fn ->
            Enum.random([0.0, 1.5, -2.25, :rand.normal(), :infinity, :neg_infinity, :nan])
          end),
        few: :rand.uniform(3)
      }
    end
  end

  defp some(value), do: if(:rand.uniform(8) == 1, do: nil, else: value.())

  defp dataset(dir, rows, sizes, opts \\ []) do
    folder = Path.join(dir, "#{System.unique_integer([:positive])}")
    File.mkdir_p!(folder)
    {parts, []} = Enum.map_reduce(sizes, rows, &Enum.split(&2, &1))

    parts
    |> Enum.with_index()
    |> Task.async_stream(
      fn {part, index} ->
        name = String.pad_leading("#{index}", 4, "0") <> ".vortex"
        opts = [schema: @schema, durability: :none]
        Vortex.write!(Path.join(folder, name), Array.from_rows!(part, schema: @schema), opts)
      end,
      timeout: :infinity
    )
    |> Stream.run()

    Dataset.open!(folder, opts)
  end

  # The order that the documentation promises, written without the library: nulls last in both
  # directions, NaN above infinity, and equal rows in reading order.
  defp reference(rows, count, keys) do
    rows
    |> Enum.sort(fn a, b -> before?(a, b, keys) end)
    |> Enum.take(count)
    |> Enum.map(& &1.row)
  end

  defp before?(a, b, []), do: a.row <= b.row

  defp before?(a, b, [{direction, key} | keys]) do
    case {rank(a[key]), rank(b[key])} do
      {same, same} -> before?(a, b, keys)
      {nil, _} -> false
      {_, nil} -> true
      {x, y} -> if direction == :asc, do: x < y, else: x > y
    end
  end

  defp rank(nil), do: nil
  defp rank(:neg_infinity), do: {0, 0}
  defp rank(number) when is_number(number), do: {1, number}
  defp rank(:infinity), do: {2, 0}
  defp rank(:nan), do: {3, 0}
  defp rank(text), do: text

  defp top(source, count, keys, opts \\ []),
    do: source |> Vortex.top!(count, keys, opts) |> Array.to_columns!() |> Map.fetch!("row")

  @orders [
    [asc: :key],
    [desc: :key],
    [desc: :text],
    [asc: :text, desc: :row],
    [desc: :share],
    [asc: :share, asc: :text],
    [asc: :few, desc: :key, asc: :share],
    [desc: :few]
  ]

  # Every order and count for few files, and a share of them for many, which take long to read
  # with a debug build. The stress run does all of them.
  for {files, each, concurrency, orders, counts, tag} <- [
        {1, 900, [1, 4, 16], 0..7, [1, 10, 100, 1_000], :default},
        {10, 90, [1, 4, 16], 0..7, [1, 10, 100, 1_000], :default},
        {100, 9, [16], 6..7, [10, 1_000], :default},
        {1_000, 1, [16], 7..7, [100], :default},
        {100, 9, [1, 4, 16], 0..7, [1, 10, 100, 1_000], :stress},
        {1_000, 1, [1, 4, 16], 6..7, [1, 10, 100, 1_000], :stress}
      ] do
    @tag [{tag, true}]
    @tag timeout: 600_000
    test "gives the same rows as sorting everything, from #{files} files (#{tag})", context do
      :rand.seed(:exsss, {26, 12, unquote(files)})
      rows = rows(unquote(files * each))

      for concurrency <- unquote(concurrency) do
        sizes = List.duplicate(unquote(each), unquote(files))
        source = dataset(context.tmp_dir, rows, sizes, concurrency: concurrency)

        for keys <- Enum.slice(@orders, unquote(Macro.escape(orders))),
            count <- unquote(counts) do
          assert top(source, count, keys, timeout: 300_000) == reference(rows, count, keys),
                 "#{concurrency} at a time, top #{count} by #{inspect(keys)}"
        end
      end
    end
  end

  # Enough rows for a threshold, which leaves out blocks of the file by their statistics.
  @many 140_000

  # Compares with sorting the table in memory.
  defp check_large(dir, name, columns, keys, counts) do
    rows = columns |> hd() |> elem(1) |> Array.length()
    numbers = for row <- 0..(rows - 1), into: <<>>, do: <<row::little-signed-64>>
    table = Array.from_columns!([{:row, Array.from_buffer!(numbers, :i64)} | columns])
    path = Path.join(dir, "#{name}.vortex")
    Vortex.write!(path, table, durability: :none)
    file = Vortex.open!(path)
    row = &(&1 |> Array.child!(:row) |> Array.to_list!(max_rows: rows))
    part = file |> Vortex.scan() |> Vortex.row_range(1_000, rows - 3_000)
    part = Vortex.filter(part, Vortex.expr(row != 1_001))
    some = table |> Array.slice!(1_000, rows - 3_000) |> Array.filter!(Vortex.expr(row != 1_001))

    for keys <- keys, {source, table} <- [{file, table}, {part, some}] do
      expected = table |> Array.sort!(keys) |> row.()

      for count <- counts do
        assert source |> Vortex.top!(count, keys) |> row.() == Enum.take(expected, count),
               "#{name}, top #{count} by #{inspect(keys)}"
      end
    end

    Vortex.close(file)
  end

  # The best rows are at one end, anywhere, or tied in many blocks.
  @places [
    up: quote(do: & &1),
    any: quote(do: fn _ -> :rand.uniform(200_000) end),
    few: quote(do: fn _ -> :rand.uniform(3) end)
  ]

  for {place, at} <- @places do
    @tag timeout: 600_000
    test "gives the same rows as sorting a large file, #{place}", %{tmp_dir: dir} do
      :rand.seed(:exsss, {26, 12, 23})

      column = fn dtype, value ->
        values =
          for row <- 1..@many,
              do: if(:rand.uniform(50) > 1, do: value.(unquote(at).(row)))

        Array.from_list!(values, dtype: {:nullable, dtype})
      end

      share = fn place ->
        case rem(place, 1_000) do
          0 -> Enum.random([:nan, :infinity, :neg_infinity])
          1 -> Enum.random([0.0, -0.0])
          _ -> (place - 70_000) / 8
        end
      end

      columns = [
        half: Array.from_list!(for(row <- 1..@many, do: rem(row, 2))),
        text: column.(:utf8, &"é-a-start-of-some-length-#{&1}"),
        share: column.(:f64, share),
        price: column.({:decimal, 20, 2}, &Decimal.new(1, &1, -2)),
        at: column.({:timestamp, :us, "UTC"}, &DateTime.from_unix!(&1 * 7, :microsecond)),
        flag: column.(:bool, &(rem(&1, 2) == 0))
      ]

      keys = [
        [asc: :text],
        [desc: :text, desc: :half],
        [asc: :share, desc: :half],
        [desc: :share, desc: :half],
        [asc: :price, desc: :half],
        [desc: :at, asc: :text],
        [asc: :flag, desc: :half]
      ]

      check_large(dir, unquote(place), columns, keys, [10, 3_000])
    end
  end

  # A single number needs more rows for a threshold.
  test "gives the same rows as sorting a large file by a number", %{tmp_dir: dir} do
    :rand.seed(:exsss, {26, 12, 24})
    rows = 1..600_000
    nan = <<0x7FF8000000000000::little-64>>
    # The sign of a NaN does not matter.
    other = <<0xFFF8000000000001::little-64>>

    share = fn
      row when rem(row, 100_003) == 0 -> Enum.random([nan, other])
      row -> <<(row - 300_000) * 0.5::little-float-64>>
    end

    zero = fn _ -> <<Enum.random([0.0, -0.0])::little-float-64>> end

    columns = [
      up: Array.from_buffer!(for(row <- rows, into: <<>>, do: <<row::little-signed-64>>), :i64),
      few: Array.from_buffer!(for(row <- rows, into: <<>>, do: <<div(row, 150_000)>>), :u8),
      share: Array.from_buffer!(for(row <- rows, into: <<>>, do: share.(row)), :f64),
      zero: Array.from_buffer!(for(row <- rows, into: <<>>, do: zero.(row)), :f64)
    ]

    keys = [[asc: :up], [desc: :up], [asc: :few], [desc: :few], [asc: :share], [desc: :share]]
    check_large(dir, :numbers, columns, keys ++ [[desc: :zero], [asc: :zero]], [2, 10])
  end

  test "a threshold hides no failure and copes with few values", %{tmp_dir: dir} do
    path = Path.join(dir, "large.vortex")
    rows = Enum.to_list(0..(@many - 1))
    sparse = Enum.map(rows, &if(&1 in [5, 70_000, 139_999], do: &1))

    columns = [
      row: rows,
      by: Enum.map(rows, &if(&1 == 70_000, do: 0, else: 1)),
      sparse: Array.from_list!(sparse, dtype: {:nullable, :i64}),
      nan: Array.from_list!(Enum.map(rows, fn _ -> :nan end), dtype: :f64)
    ]

    Vortex.write!(path, columns, durability: :none)
    file = Vortex.open!(path)
    # Row 70,000 loses, but its value cannot be computed.
    failing = Vortex.select(file, row: Vortex.expr(div(row, by)))
    assert {:error, %Error{}} = Vortex.top(failing, 3, desc: Vortex.expr(row))
    failing = Vortex.filter(file, Vortex.expr(div(row, by) >= 0))
    assert {:error, %Error{}} = Vortex.top(failing, 3, desc: :row)

    assert top(file, 3, desc: :sparse) == [139_999, 70_000, 5]
    assert top(file, 5, desc: :sparse) == [139_999, 70_000, 5, 0, 1]
    assert top(file, 5, asc: :sparse) == [5, 70_000, 139_999, 0, 1]
    assert top(file, 3, desc: :nan) == [0, 1, 2]
    assert top(file, 3, asc: :nan, desc: :row) == [139_999, 139_998, 139_997]
  end

  test "copes with empty and very uneven files", %{tmp_dir: dir} do
    :rand.seed(:exsss, {26, 12, 21})
    rows = rows(5_000)

    for sizes <- [[0, 5_000, 0], [4_990, 0, 1, 1, 0, 8], [3, 0, 0, 4_997], [0, 0, 5_000]] do
      source = dataset(dir, rows, sizes, concurrency: 3)

      for keys <- [[desc: :key], [asc: :text, asc: :few]], count <- [1, 700, 9_000] do
        assert top(source, count, keys) == reference(rows, count, keys)
      end
    end

    empty = dataset(dir, [], [0, 0, 0])
    assert top(empty, 5, :key) == []
  end

  test "filters, orders by a column it does not return, and renames", %{tmp_dir: dir} do
    :rand.seed(:exsss, {26, 12, 22})
    rows = rows(1_000)
    source = dataset(dir, rows, List.duplicate(50, 20))
    matching = Enum.filter(rows, &(&1.few == 2 and &1.key != nil and &1.key > 0))
    query = Vortex.filter(source, Vortex.expr(few == 2 and key > 0))

    assert top(query, 25, desc: :share, asc: :text) ==
             reference(matching, 25, desc: :share, asc: :text)

    assert query |> Vortex.select(row: Vortex.expr(row * 2)) |> top(25, desc: :text) ==
             matching |> reference(25, desc: :text) |> Enum.map(&(&1 * 2))

    assert top(query, 10_000, :key) == reference(matching, 10_000, asc: :key)
    assert source |> Vortex.filter(Vortex.expr(few > 5)) |> top(3, :key) == []
  end

  test "counts a column that a file lacks as null", %{tmp_dir: dir} do
    write = fn name, columns -> Vortex.write!(Path.join(dir, name), columns) end
    write.("1.vortex", row: [0, 1], key: [5, nil])
    write.("2.vortex", row: [2, 3])
    write.("3.vortex", row: [4, 5], key: [9, 1])
    source = Dataset.open!(dir, missing: nil)
    assert top(source, 10, :key) == [5, 0, 4, 1, 2, 3]
    assert top(source, 2, desc: :key) == [4, 0]
    assert top(source, 4, desc: :key) == [4, 0, 5, 1]
  end

  test "keeps the limit on bytes over all files", %{tmp_dir: dir} do
    rows = for row <- 0..199, do: %{row: row, key: row, text: nil, share: nil, few: 1}
    # Different texts, since a repeated one is stored once.
    rows = Enum.map(rows, &%{&1 | text: Base.encode16(:rand.bytes(500))})
    source = dataset(dir, rows, List.duplicate(20, 10))
    # Each file holds 20 kB, and the ten together 200 kB.
    assert length(top(source, 200, :key, max_bytes: 400_000)) == 200

    assert {:error, %Error{code: :resource_limit, operation: :top} = error} =
             Vortex.top(source, 200, :key, max_bytes: 100_000)

    assert error.message =~ "over max_bytes: 100000"
    # Rows that lose their place no longer count.
    assert top(source, 20, [desc: :key], max_bytes: 100_000) == Enum.to_list(199..180//-1)
  end

  test "memory does not grow with the number of files", %{tmp_dir: dir} do
    # Every file improves on the ones before, so none is turned away early.
    rows =
      for row <- 0..5_999,
          do: %{row: row, key: row, text: Base.encode16(:rand.bytes(1_000)), share: nil, few: 1}

    [few, many] =
      for files <- [15, 300] do
        source =
          dataset(dir, Enum.take(rows, files * 20), List.duplicate(20, files), concurrency: 4)

        Enum.each(Process.list(), &:erlang.garbage_collect/1)
        before = Runtime.stats().array_bytes
        parent = self()
        sampler = spawn_link(fn -> sample(parent, 0) end)
        assert length(top(source, 20, desc: :key)) == 20
        send(sampler, :stop)
        assert_receive {:peak, peak}
        peak - before
      end

    # 20 rows are 40 kB. At most the result, the rows that wait for their turn and the results of
    # eight files are there at once, and garbage of finished tasks for a moment. Holding the
    # best rows of every file would take 12 MB.
    assert many < 1_000_000
    assert many < 4 * max(few, 100_000)
  end

  defp sample(parent, peak) do
    peak = max(peak, Runtime.stats().array_bytes)

    receive do
      :stop -> send(parent, {:peak, peak})
    after
      0 -> sample(parent, peak)
    end
  end
end
