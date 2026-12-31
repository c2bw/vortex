defmodule Vortex.ReadAheadTest do
  # Queries that may stop early start their row splits step by step. The rows are those of a query
  # that reads everything.
  use ExUnit.Case, async: true

  import Vortex.Expr
  alias Vortex.{Array, Error}

  @rows 30_000

  setup_all do
    rows =
      for id <- 0..(@rows - 1) do
        %{
          "id" => id,
          # Rare in most blocks, and in some there is none.
          "level" => if(rem(id, 11) != 0, do: rem(id * 7_919, 1_000)),
          "text" => if(rem(id, 5) != 0, do: "text #{rem(id * 31, 700)} of a row")
        }
      end

    columns = for name <- ["id", "level", "text"], do: {name, Enum.map(rows, & &1[name])}
    bytes = Array.to_binary!(Array.from_columns!(columns), chunk_rows: 1_000)
    file = Vortex.open!({:binary, bytes})
    %{opened: file, rows: rows}
  end

  defp matching(rows, below), do: Enum.filter(rows, &(&1["level"] != nil and &1["level"] < below))
  defp below(plan, level), do: Vortex.filter(plan, lt(col("level"), level))
  defp rows(plan), do: plan |> Vortex.collect!() |> Array.to_rows!()

  defp streamed(plan, opts),
    do: plan |> Vortex.stream!(opts) |> Enum.flat_map(&Array.to_rows!/1)

  test "a filter with a limit returns the first rows that match", %{opened: file, rows: rows} do
    for below <- [0, 1, 40, 1_000], limit <- [0, 1, 10, 1_999, 1_000_000] do
      plan = file |> below(below) |> Vortex.limit(limit)
      expected = rows |> matching(below) |> Enum.take(limit)
      assert rows(plan) == expected
      assert Vortex.count!(plan) == length(expected)
      assert streamed(plan, []) == expected
      assert streamed(plan, batch_size: 7, prefetch: 2) == expected
    end
  end

  test "the same in a range that cuts blocks", %{opened: file, rows: rows} do
    for {start, count} <- [{0, 1}, {999, 2}, {1_500, 7_001}, {29_990, 100}],
        limit <- [3, 5_000] do
      plan = file |> below(300) |> Vortex.row_range(start, count) |> Vortex.limit(limit)
      expected = rows |> Enum.slice(start, count) |> matching(300) |> Enum.take(limit)
      assert rows(plan) == expected
      assert Vortex.count!(plan) == length(expected)
      assert streamed(plan, batch_size: 100) == expected
    end
  end

  test "streams return all rows in order, whatever the budget", %{opened: file, rows: rows} do
    for opts <- [[], [batch_size: 90], [batch_size: 90, prefetch: 3], [max_bytes: 4_000]] do
      assert streamed(Vortex.scan(file), opts) == rows
      assert streamed(below(file, 500), opts) == matching(rows, 500)
      assert streamed(Vortex.limit(Vortex.scan(file), 2_345), opts) == Enum.take(rows, 2_345)

      assert streamed(Vortex.row_range(file, 2_345, 1_111), opts) ==
               Enum.slice(rows, 2_345, 1_111)

      batches = file |> below(500) |> Vortex.stream!(opts) |> Enum.to_list()
      assert Enum.all?(batches, &(Array.nbytes(&1) <= (opts[:max_bytes] || 67_108_864)))
    end
  end

  test "limits on the result hold", %{opened: file} do
    plan = file |> below(1_000) |> Vortex.limit(5_000)
    assert {:error, %Error{code: :resource_limit}} = Vortex.collect(plan, max_rows: 4_999)
    assert {:ok, _} = Vortex.collect(plan, max_rows: 5_000)
    assert {:error, %Error{code: :resource_limit}} = Vortex.collect(plan, max_bytes: 10_000)
  end
end
