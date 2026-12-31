defmodule Vortex.TopTest do
  # Not async: one test measures the native memory of the whole VM, and others arm `:small_top`.
  use ExUnit.Case, async: false

  require Vortex
  alias Vortex.{Array, Dataset, Error, Native, Runtime, Storage}
  alias Vortex.Test.RangeServer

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
  # With `:small_top`, a file is treated like one with 64 times the rows. One test does without.
  @many 2_200
  @small [chunk_rows: 128]

  # Compares with sorting the table in memory, once for each list of keys.
  defp check_large(dir, name, columns, keys, counts, opts) do
    rows = columns |> hd() |> elem(1) |> Array.length()
    numbers = for row <- 0..(rows - 1), into: <<>>, do: <<row::little-signed-64>>
    table = Array.from_columns!([{:row, Array.from_buffer!(numbers, :i64)} | columns])
    path = Path.join(dir, "#{name}.vortex")
    Vortex.write!(path, table, [durability: :none] ++ opts)
    file = Vortex.open!(path)
    server = RangeServer.start(File.read!(path))
    on_exit(fn -> RangeServer.stop(server) end)
    client = Storage.new!(endpoint: elem(server, 3), allow_http: true)
    remote = Vortex.open!(Storage.object(client, "large.vortex"))
    row = &(&1 |> Array.child!(:row) |> Array.to_list!(max_rows: rows))
    part = file |> Vortex.scan() |> Vortex.row_range(20, rows - 50)
    part = Vortex.filter(part, Vortex.expr(row != 21))

    for keys <- keys do
      all = table |> Array.sort!(keys) |> row.()
      some = Enum.filter(all, &(&1 >= 20 and &1 < rows - 30 and &1 != 21))

      for {source, expected} <- [{file, all}, {remote, all}, {part, some}], count <- counts do
        if opts == @small, do: Native.test_fault_arm(:small_top)

        assert source |> Vortex.top!(count, keys) |> row.() == Enum.take(expected, count),
               "#{name}, top #{count} by #{inspect(keys)}"
      end
    end

    Enum.each([file, remote], &Vortex.close/1)
    Storage.close(client)
  end

  # The best rows are at one end, anywhere, or tied in many blocks.
  @places [
    up: quote(do: & &1),
    any: quote(do: fn _ -> :rand.uniform(3_000) end),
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
        case rem(place, 100) do
          0 -> Enum.random([:nan, :infinity, :neg_infinity])
          1 -> Enum.random([0.0, -0.0])
          _ -> (place - 1_100) / 8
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

      check_large(dir, unquote(place), columns, keys, [10, 47], @small)
    end
  end

  # A single number needs more rows for a bound.
  test "gives the same rows as sorting a large file by a number", %{tmp_dir: dir} do
    :rand.seed(:exsss, {26, 12, 24})
    rows = 1..9_400
    nan = <<0x7FF8000000000000::little-64>>
    # The sign of a NaN does not matter.
    other = <<0xFFF8000000000001::little-64>>

    share = fn
      row when rem(row, 1_567) == 0 -> Enum.random([nan, other])
      row -> <<(row - 4_700) * 0.5::little-float-64>>
    end

    zero = fn _ -> <<Enum.random([0.0, -0.0])::little-float-64>> end

    columns = [
      up: Array.from_buffer!(for(row <- rows, into: <<>>, do: <<row::little-signed-64>>), :i64),
      few: Array.from_buffer!(for(row <- rows, into: <<>>, do: <<div(row, 2_350)>>), :u8),
      share: Array.from_buffer!(for(row <- rows, into: <<>>, do: share.(row)), :f64),
      zero: Array.from_buffer!(for(row <- rows, into: <<>>, do: zero.(row)), :f64)
    ]

    keys = [[asc: :up], [desc: :up], [asc: :few], [desc: :few], [asc: :share], [desc: :share]]
    keys = keys ++ [[desc: :zero], [asc: :zero]]
    check_large(dir, :numbers, columns, keys, [2, 10], @small)
  end

  test "gives the same rows as sorting a file that is large without help", %{tmp_dir: dir} do
    :rand.seed(:exsss, {26, 12, 25})
    rows = 1..140_000
    up = for row <- rows, into: <<>>, do: <<div(row, 9)::little-signed-64>>
    any = for _ <- rows, into: <<>>, do: <<:rand.uniform(500)::little-signed-64>>
    columns = [up: Array.from_buffer!(up, :i64), any: Array.from_buffer!(any, :i64)]
    check_large(dir, :full, columns, [[desc: :up, asc: :any], [asc: :any, desc: :up]], [10], [])
  end

  test "a bound hides no failure and copes with few values", %{tmp_dir: dir} do
    path = Path.join(dir, "large.vortex")
    rows = Enum.to_list(0..(@many - 1))
    sparse = Enum.map(rows, &if(&1 in [5, 1_100, 2_199], do: &1))

    columns = [
      row: rows,
      by: Enum.map(rows, &if(&1 == 1_100, do: 0, else: 1)),
      sparse: Array.from_list!(sparse, dtype: {:nullable, :i64}),
      nan: Array.from_list!(Enum.map(rows, fn _ -> :nan end), dtype: :f64)
    ]

    Vortex.write!(path, columns, [durability: :none] ++ @small)
    file = Vortex.open!(path)

    top = fn source, count, keys ->
      Native.test_fault_arm(:small_top)
      with {:ok, best} <- Vortex.top(source, count, keys), do: Array.to_columns!(best)["row"]
    end

    # Row 1,100 loses, but its value cannot be computed.
    failing = Vortex.select(file, row: Vortex.expr(div(row, by)))
    assert {:error, %Error{}} = top.(failing, 3, desc: Vortex.expr(row), asc: Vortex.expr(by))
    failing = Vortex.filter(file, Vortex.expr(div(row, by) >= 0))
    assert {:error, %Error{}} = top.(failing, 3, desc: :row, asc: :by)

    for more <- [[], [asc: :row]] do
      assert top.(file, 3, [desc: :sparse] ++ more) == [2_199, 1_100, 5]
      assert top.(file, 5, [desc: :sparse] ++ more) == [2_199, 1_100, 5, 0, 1]
      assert top.(file, 5, [asc: :sparse] ++ more) == [5, 1_100, 2_199, 0, 1]
      assert top.(file, 3, [desc: :nan] ++ more) == [0, 1, 2]
    end

    assert top.(file, 3, asc: :nan, desc: :row) == [2_199, 2_198, 2_197]
  end

  # Writes `rows`, but changes the value of one after the statistics were made, to one that wins.
  # Only a reader of its block sees that.
  defp write_changed(path, rows, changed, opts) do
    values = for row <- rows, into: <<>>, do: <<row * 1_000_003::little-signed-64>>

    table =
      Array.from_columns!(row: Array.from_buffer!(values, :i64), one: Enum.map(rows, &(&1 * 0)))

    Vortex.write!(path, table, [compression: :none, durability: :none] ++ opts)
    bytes = File.read!(path)
    old = <<(changed - 1) * 1_000_003::little-signed-64, changed * 1_000_003::little-signed-64>>
    assert [{at, 16}] = :binary.matches(bytes, old)
    <<head::binary-size(^at), _::128, rest::binary>> = bytes
    huge = <<4_000_000_000_000_000_000::little-signed-64>>
    File.write!(path, [head, huge, huge, rest])
  end

  test "reads no blocks that hold none of the best rows, also over HTTP", %{tmp_dir: dir} do
    path = Path.join(dir, "blocks.vortex")
    write_changed(path, 1..@many, 1_100, @small)
    best = Enum.map(2_200..2_198//-1, &(&1 * 1_000_003))
    keys = [desc: :row, asc: :one]
    server = RangeServer.start(File.read!(path))
    on_exit(fn -> RangeServer.stop(server) end)
    client = Storage.new!(endpoint: elem(server, 3), allow_http: true, cache_bytes: 0)

    for source <- [path, Storage.object(client, "blocks.vortex")] do
      file = Vortex.open!(source)
      # A smaller file is read as a whole, so the change does show.
      assert hd(top(file, 3, keys)) == 4_000_000_000_000_000_000
      Native.test_fault_arm(:small_top)
      assert top(file, 3, keys) == best
      Vortex.close(file)
    end

    Storage.close(client)
  end

  test "reads no small files that hold none of the best rows", %{tmp_dir: dir} do
    write_changed(Path.join(dir, "2.vortex"), 1..20, 10, [])
    source = Dataset.open!(dir, concurrency: 1)
    assert hd(top(source, 3, desc: :row)) == 4_000_000_000_000_000_000

    Vortex.write!(Path.join(dir, "1.vortex"),
      row: Enum.map(101..120, &(&1 * 1_000_003)),
      one: List.duplicate(0, 20)
    )

    source = Dataset.open!(dir, concurrency: 1)

    for keys <- [[desc: :row], [desc: :row, asc: :one]] do
      assert top(source, 3, keys) == Enum.map(120..118//-1, &(&1 * 1_000_003))
    end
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
