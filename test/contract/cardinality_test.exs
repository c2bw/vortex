defmodule Vortex.CardinalityTest do
  # Not async: the stress tests measure the resident memory of the whole VM.
  use ExUnit.Case, async: false

  alias Vortex.{Array, Dataset, Error, Runtime}

  @moduletag :tmp_dir

  # Every aggregate whose state grows with the values, and some whose state does not.
  @growing [
    distinct: {:count_distinct, :id},
    texts: {:count_distinct, :text},
    median: {:median, :id}
  ]
  @fixed [
    n: :count,
    total: {:sum, :id},
    mean: {:mean, :id},
    high: {:max, :id},
    dev: {:stddev, :id}
  ]

  # `of` gives the group of a row.
  defp dataset(dir, rows, files, of) do
    each = div(rows, files)

    0..(files - 1)
    |> Task.async_stream(
      fn file ->
        ids = Enum.to_list((file * each)..(file * each + each - 1))
        path = Path.join(dir, "#{String.pad_leading("#{file}", 5, "0")}.vortex")
        columns = [id: ids, group: Enum.map(ids, of), text: Enum.map(ids, &"text of row #{&1}")]
        Vortex.write!(path, columns, durability: :none)
      end,
      timeout: :infinity
    )
    |> Stream.run()

    Dataset.open!(dir)
  end

  for {groups, rows, files, tag} <- [
        {1_000, 20_000, 10, :default},
        {20_000, 20_000, 10, :default},
        {5, 5_000, 250, :default},
        {10_000, 100_000, 10, :stress},
        {100_000, 200_000, 20, :stress},
        {1_000_000, 1_000_000, 20, :stress},
        {1_000, 100_000, 2_000, :stress}
      ] do
    @tag [{tag, true}]
    @tag timeout: 600_000
    test "#{groups} groups of #{rows} rows in #{files} files", %{tmp_dir: dir} do
      groups = unquote(groups)
      rows = unquote(rows)
      source = dataset(dir, rows, unquote(files), &rem(&1 * 7, groups))
      opts = [max_bytes: 2_000_000_000, max_rows: groups, timeout: 300_000]

      result =
        source
        |> Vortex.group_by!(:group, @growing ++ @fixed, opts)
        |> Array.to_columns!(max_rows: groups, max_bytes: 1_000_000_000)

      expected = Enum.group_by(0..(rows - 1), &rem(&1 * 7, groups))
      assert length(result["group"]) == groups

      [
        result["group"],
        result["n"],
        result["total"],
        result["high"],
        result["distinct"],
        result["texts"]
      ]
      |> Enum.zip()
      |> Enum.each(fn {group, n, total, high, distinct, texts} ->
        ids = expected[group]
        count = length(ids)
        assert {n, distinct, texts} == {count, count, count}
        assert {total, high} == {Enum.sum(ids), List.last(ids)}
      end)
    end
  end

  test "one group with nearly all rows, and long keys", %{tmp_dir: dir} do
    long = String.duplicate("key ", 500)
    source = dataset(dir, 6_000, 6, &if(rem(&1, 100) == 0, do: long <> "#{&1}", else: "most"))
    result = Vortex.group_by!(source, :group, [n: :count], order_by: [desc: :n])
    counts = Array.to_columns!(result)
    assert hd(counts["group"]) == "most"
    assert counts["n"] == [5_940 | List.duplicate(1, 60)]
    # The 60 keys take 120 kB, once in the index and once in the result.
    assert {:error, %Error{code: :resource_limit}} =
             Vortex.group_by(source, :group, [], max_bytes: 200_000)
  end

  describe "limits" do
    setup %{tmp_dir: dir}, do: %{source: dataset(dir, 20_000, 10, &rem(&1, 5_000))}

    test "hold over all files, and free everything", %{source: source} do
      before = settled()

      for {aggregates, opts} <- [
            {[], [max_rows: 4_999]},
            {[], [max_bytes: 100_000]},
            {[d: {:count_distinct, :id}], [max_bytes: 700_000]},
            {[d: {:count_distinct, :text}], [max_bytes: 1_000_000]},
            {[t: {:max, :text}], [max_bytes: 200_000]}
          ] do
        for _ <- 1..3 do
          assert {:error, %Error{code: :resource_limit, retryable: false} = error} =
                   Vortex.group_by(source, :group, aggregates, opts)

          assert error.message =~ if(opts[:max_rows], do: "max_rows", else: "max_bytes")
        end
      end

      for aggregates <- [[d: {:count_distinct, :id}], [d: {:median, :id}]] do
        assert {:error, %Error{code: :resource_limit, operation: :aggregate}} =
                 Vortex.aggregate(source, aggregates, max_bytes: 100_000)
      end

      # Files that were being read when the limit was hit stop within one batch.
      assert Enum.any?(1..300, fn _ -> settled() == before or Process.sleep(10) != :ok end)
      assert Array.length(Vortex.group_by!(source, :group, [], max_rows: 5_000)) == 5_000
    end

    test "count what is held, not what has passed", %{tmp_dir: dir} do
      # The same 2,000 values in 30 files, and maxima that every row replaces.
      folder = Path.join(dir, "same")
      File.mkdir!(folder)

      for file <- 1..30 do
        texts = for row <- 1..2_000, do: String.pad_leading("#{file * 2_000 + row}", 200, "0")
        columns = [id: Enum.to_list(1..2_000), text: texts]
        Vortex.write!(Path.join(folder, "#{file + 10}.vortex"), columns, durability: :none)
      end

      source = Dataset.open!(folder)
      opts = [max_bytes: 200_000]
      assert %{d: 2_000} = Vortex.aggregate!(source, [d: {:count_distinct, :id}], opts)
      last = String.pad_leading("62000", 200, "0")

      assert %{high: ^last, last: ^last} =
               Vortex.aggregate!(source, [high: {:max, :text}, last: {:last, :text}], opts)
    end
  end

  defp settled do
    Enum.each(Process.list(), &:erlang.garbage_collect/1)
    Runtime.stats().array_bytes
  end
end
