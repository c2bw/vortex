defmodule Vortex.LongTextTest do
  # Columns of long text are written in blocks of a few megabytes, see `text.rs`.
  use ExUnit.Case, async: true

  alias Vortex.Array

  @editions ["core2025.05.0", "core2025.10.0", "core2026.08.3"]

  defp noise(bytes),
    do: bytes |> :rand.bytes() |> Base.encode64() |> binary_part(0, bytes)

  defp round_trip(table, opts \\ []) do
    binary = Array.to_binary!(table, opts)
    file = Vortex.open!({:binary, binary})
    assert Vortex.collect!(file) |> Array.to_columns!() == Array.to_columns!(table)
    {file, byte_size(binary)}
  end

  test "a block holds megabytes and not a fixed number of rows" do
    table = Array.from_columns!(t: for(_ <- 1..4_000, do: noise(3_000)))
    {file, size} = round_trip(table)
    assert size < 0.85 * 12_000_000

    # A stream gives a batch for each block.
    rows = file |> Vortex.stream!(max_bytes: 0xFFFFFFFF) |> Enum.map(&Array.length/1)
    assert length(rows) in 2..5
    assert Enum.sum(rows) == 4_000
  end

  test "nulls, empty text, characters of several bytes and nested columns" do
    text = fn i ->
      case rem(i, 7) do
        0 -> nil
        1 -> ""
        n -> String.duplicate("é€𝄞", rem(i, 90)) <> noise(300 * n)
      end
    end

    rows =
      for i <- 1..1_500 do
        %{
          id: i,
          text: text.(i),
          bytes: :rand.bytes(700),
          nested: %{inner: %{text: text.(i + 1)}, n: i},
          list: [text.(i)]
        }
      end

    table = Array.from_rows!(rows, schema: schema())

    for compression <- [:default, :compact, :none],
        do: round_trip(table, compression: compression)

    for edition <- @editions, do: round_trip(table, edition: edition)

    round_trip(table, column_compression: [nested: :compact, text: :none])
    round_trip(table, chunk_rows: 10)
  end

  defp schema do
    text = {:nullable, :utf8}

    [
      id: :i64,
      text: text,
      bytes: :binary,
      nested: {:struct, [inner: {:struct, [text: text]}, n: :i64]},
      list: {:list, text}
    ]
  end

  test "text that turns short, constant or repetitive after the first rows" do
    first = for _ <- 1..8_192, do: noise(300)
    few = for _ <- 1..50, do: noise(2_000)

    for rest <- [
          List.duplicate("same", 9_000),
          Enum.map(1..9_000, &"short #{&1}"),
          Enum.map(1..9_000, &Enum.at(few, rem(&1, 50)))
        ] do
      {_, size} = round_trip(Array.from_columns!(t: first ++ rest))
      assert size < 3_000_000
    end
  end

  test "text that repeats keeps its dictionary" do
    values = for _ <- 1..200, do: noise(3_000)
    table = Array.from_columns!(t: for(i <- 1..8_192, do: Enum.at(values, rem(i * 7, 200))))
    {_, size} = round_trip(table)
    assert size < 700_000
  end

  test "distinct values of several megabytes share one dictionary" do
    values = List.to_tuple(for _ <- 1..1_000, do: noise(4_000))

    for compression <- [:default, :compact] do
      rows = for(i <- 1..4_000, do: elem(values, rem(i * 7, 1_000)))
      {_, size} = round_trip(Array.from_columns!(t: rows), compression: compression)
      # A dictionary of 2 MiB is full before anything repeats, which gives 12 MB.
      assert size < 3_500_000
    end
  end

  test "repeated text with nulls, as binaries, and in all editions" do
    for share <- [20, 300] do
      values = List.to_tuple(for _ <- 1..share, do: noise(2_000))
      text = for i <- 1..700, do: if(rem(i, 5) > 0, do: elem(values, rem(i * i, share)))
      types = [t: {:nullable, :utf8}, b: {:nullable, :binary}, n: :i64]
      table = Array.from_columns!([t: text, b: text, n: Enum.to_list(1..700)], schema: types)
      for edition <- @editions, do: round_trip(table, edition: edition)
      round_trip(table, compression: :compact, chunk_rows: 100)
    end
  end
end
