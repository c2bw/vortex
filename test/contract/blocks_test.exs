defmodule Vortex.BlocksTest do
  # How batches, ranges and lazy arrays share the blocks of a file.
  use ExUnit.Case, async: true

  # A debug build reads a batch for every row slowly, above all next to other tests.
  @moduletag timeout: 180_000

  require Vortex
  alias Vortex.{Array, Cursor, Scan}

  # A file is written in blocks of 8,192 rows.
  @rows 8_192

  defp open(columns, opts \\ []) do
    table = Array.from_columns!(columns)
    Vortex.open!({:binary, Array.to_binary!(table, opts)})
  end

  defp noise(bytes),
    do: bytes |> :crypto.strong_rand_bytes() |> Base.encode64() |> binary_part(0, bytes)

  defp batches(source, opts) do
    {:ok, cursor} = source |> Vortex.scan() |> Scan.cursor(opts)

    Stream.repeatedly(fn -> Cursor.next(cursor) end)
    |> Stream.take_while(&(&1 != :eof))
    |> Enum.map(fn {:ok, batch} -> batch end)
  end

  describe "a batch for every row" do
    for {name, values} <- [
          numbers: quote(do: Enum.map(1..@rows, &rem(&1 * 7919, 10_007))),
          text: quote(do: Enum.map(1..@rows, &"a text that is not stored inline #{&1}")),
          nullable: quote(do: Enum.map(1..@rows, &if(rem(&1, 3) > 0, do: &1 / 7))),
          lists: quote(do: Enum.map(1..@rows, &Enum.to_list(1..rem(&1, 4)//1)))
        ] do
      test "of a whole block of #{name}" do
        values = unquote(values)
        file = open(v: values)
        batches = batches(file, batch_size: 1, max_bytes: 0xFFFFFFFF)
        assert length(batches) == @rows
        assert Enum.flat_map(batches, &Array.to_columns!(&1)["v"]) == values
      end
    end

    test "of a filtered table, a stream and a stream that reads ahead" do
      file = open(n: Enum.to_list(1..@rows), t: Enum.map(1..@rows, &"the text of row #{&1}"))
      wanted = for n <- 1..@rows, rem(n, 3) > 0, do: "the text of row #{n}"
      query = Vortex.filter(file, Vortex.expr(rem(n, 3) > 0))

      for opts <- [[], [prefetch: 4]] do
        rows =
          query
          |> Vortex.stream!([batch_size: 1] ++ opts)
          |> Enum.flat_map(&Array.to_columns!(&1)["t"])

        assert rows == wanted
      end
    end
  end

  test "lazy operations on the result of the last one do not nest without bound" do
    count = 1_500
    text = Enum.map(1..(count + 10), &"a text that is not stored inline #{&1}")
    table = Array.from_columns!(n: Enum.to_list(1..(count + 10)), t: text)
    rest = Enum.take(text, -10)

    all_but_first = fn a ->
      Array.from_list!([false | List.duplicate(true, Array.length(a) - 1)])
    end

    slice = fn a -> Array.slice!(a, 1, Array.length(a) - 1) end
    filter = fn a -> Array.filter!(a, all_but_first.(a)) end

    for step <- [slice, filter] do
      last = Enum.reduce(1..count, table, fn _, a -> step.(a) end)
      assert Array.to_columns!(last)["t"] == rest
    end

    mixed = Enum.reduce(1..div(count, 2), table, fn _, a -> a |> slice.() |> filter.() end)
    assert Array.to_columns!(mixed)["t"] == rest

    one = Array.from_columns!(n: [0], t: ["one"])

    grown = Enum.reduce(1..count, one, fn _, a -> Array.concat!([a, one]) end)
    assert Array.to_columns!(grown)["n"] == List.duplicate(0, count + 1)

    # Drops the first row and appends one, which wraps a slice into chunks each time.
    window = Enum.reduce(1..count, table, fn _, a -> Array.concat!([slice.(a), one]) end)
    assert Array.length(window) == count + 10
    assert Array.to_columns!(window)["t"] == rest ++ List.duplicate("one", count)
  end

  test "small batches of a block over the byte budget hold only their rows" do
    text = for _ <- 1..@rows, do: noise(1_000)
    file = open(n: Enum.to_list(1..@rows), t: text)
    batches = batches(file, batch_size: 64, max_bytes: 1024 * 1024)

    assert length(batches) == div(@rows, 64)
    assert Enum.all?(batches, &(&1.nbytes < 100 * 1024))
    assert Enum.flat_map(batches, &Array.to_columns!(&1)["t"]) == text

    # Too many rows for the budget still give smaller batches.
    batches = batches(file, batch_size: @rows, max_bytes: 1024 * 1024)
    assert Enum.all?(batches, &(&1.nbytes <= 1024 * 1024))
    assert Enum.flat_map(batches, &Array.to_columns!(&1)["t"]) == text
  end

  test "what a limit cuts from filtered rows stays encoded" do
    # Decoded, 5,000 of these rows take 45 KB, and more with the text.
    count = 60_000
    small = Enum.map(1..count, &rem(&1 * 7, 50))
    host = Enum.map(1..count, &"the host with number #{rem(&1, 23)}")
    file = open(id: Enum.to_list(1..count), n: small, host: host)
    query = file |> Vortex.filter(Vortex.expr(id > 10)) |> Vortex.select([:n, :host])

    cut = [
      Vortex.collect!(Vortex.limit(query, 5_000)),
      Array.concat!(batches(Vortex.limit(query, 5_000), []))
    ]

    for rows <- cut do
      assert rows.nbytes < 20_000

      assert Array.to_columns!(rows) == %{
               "n" => Enum.slice(small, 10, 5_000),
               "host" => Enum.slice(host, 10, 5_000)
             }
    end
  end

  describe "a range of a block" do
    setup do
      text = for _ <- 1..(2 * @rows), do: noise(1_000)
      %{text: text, opened: open(n: Enum.to_list(1..(2 * @rows)), t: text)}
    end

    test "is counted and kept without the rest of the block", %{opened: file, text: text} do
      budget = [max_bytes: 1024 * 1024]

      for {query, first, count} <- [
            {Vortex.row_range(file, 0, 10), 0, 10},
            {Vortex.row_range(file, 4_000, 100), 4_000, 100},
            {Vortex.row_range(file, @rows - 5, 10), @rows - 5, 10},
            {Vortex.limit(file, 10), 0, 10}
          ] do
        rows = Vortex.collect!(query, budget)
        assert rows.nbytes < count * 1_100 + 1_000

        assert Array.to_columns!(rows) == %{
                 "n" => Enum.to_list((first + 1)..(first + count)),
                 "t" => Enum.slice(text, first, count)
               }
      end

      assert {:ok, rows} = Vortex.slice(file, 5, 10, budget)
      assert rows.nbytes < 12_000

      # More than the budget is still refused, and says so.
      assert {:error, %{code: :resource_limit}} =
               file |> Vortex.row_range(0, 2_000) |> Vortex.collect(budget)
    end

    test "that covers most of it is copied only to meet the budget", %{opened: file, text: text} do
      # A block holds about 6 MiB of this text, see `text.rs`. Its encoded bytes are fewer than
      # those of the rows.
      query = Vortex.row_range(file, 100, 6_000)
      rows = Vortex.collect!(query)
      assert rows.nbytes < 5_500_000
      assert Array.to_columns!(rows)["t"] == Enum.slice(text, 100, 6_000)

      # Three fifths of a single block.
      query = [t: Enum.take(text, 5_000)] |> open() |> Vortex.row_range(100, 3_000)
      assert Vortex.collect!(query).nbytes > 3_500_000
      rows = Vortex.collect!(query, max_bytes: 3_100_000)
      assert rows.nbytes <= 3_100_000
      assert Array.to_columns!(rows)["t"] == Enum.slice(text, 100, 3_000)
    end

    test "of numbers is compact too" do
      values = for i <- 1..100_000, do: :math.sin(i)
      file = open([v: values], compression: :none)
      rows = file |> Vortex.row_range(5, 10) |> Vortex.collect!()
      assert rows.nbytes == 80
      assert Array.to_columns!(rows)["v"] == Enum.slice(values, 5, 10)
    end
  end
end
