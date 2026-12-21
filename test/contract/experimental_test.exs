defmodule Vortex.ExperimentalTest do
  use ExUnit.Case

  alias Vortex.{Array, ArrowView, Codec, Dataset}

  defmodule Codes do
    @behaviour Vortex.Codec
    def id, do: "example.codes"
    def encode(ids), do: {Array.from_list!(ids, dtype: :u64), "v1"}
    def decode(array, "v1"), do: Array.to_list!(array)
  end

  test "codec dispatch is explicit" do
    assert Codec.decode!(Codes, Codec.encode!(Codes, [1, 2])) == [1, 2]
  end

  test "Arrow data survives its producer and honors the byte limit" do
    task =
      Task.async(fn ->
        array = Array.from_list!([10, 20, 30], dtype: :u64)
        assert {:error, _} = ArrowView.values(array, 23)
        ArrowView.values(Array.slice!(array, 1, 2), 16)
      end)

    assert {:ok, <<20::native-64, 30::native-64>>} = Task.await(task)
  end

  @tag :tmp_dir
  test "partition pruning, early halt and reusable plans", %{tmp_dir: dir} do
    for year <- [2025, 2026] do
      File.mkdir_p!(Path.join(dir, "year=#{year}"))
    end

    File.write!(Path.join(dir, "year=2025/bad.vortex"), "skip me")

    for id <- [2, 1] do
      path = Path.join(dir, "year=2026/#{id}.vortex")
      array = Array.from_columns!([{"id", [id, id]}], schema: [{"id", :u64}])
      :ok = Vortex.write(path, array)
    end

    data =
      Dataset.open!(Path.join(dir, "**/*.vortex"),
        partitions: %{"year" => "2026"},
        partition_columns: false
      )

    assert [_] = Enum.take(Vortex.stream!(data), 1)
    stream = data |> Vortex.limit(3) |> Vortex.stream!()
    assert Enum.map(stream, &Array.to_columns!/1) == [%{"id" => [1, 1]}, %{"id" => [2]}]

    other = Array.from_columns!([{"x", [1]}], schema: [{"x", :i64}])
    :ok = Vortex.write(Path.join(dir, "year=2026/3.vortex"), other)
    data = Dataset.open!(Path.join(dir, "year=2026/*.vortex"))

    assert_raise Vortex.Error, ~r/3.vortex/, fn ->
      Enum.to_list(Vortex.stream!(data))
    end

    assert_released()

    Vortex.with_file!(hd(Dataset.sources(data)), fn file ->
      assert {:ok, plan} = Vortex.prepare(Vortex.scan(file))
      assert {:ok, 2} = Vortex.count(plan)
      assert {:ok, 1} = Vortex.count(Vortex.limit(plan, 1))
      assert Array.length(Vortex.collect!(plan)) == 2
    end)
  end

  # Handles are freed when their processes are collected, including those of earlier tests.
  defp assert_released(attempts \\ 100) do
    for pid <- Process.list(), do: :erlang.garbage_collect(pid)

    case Vortex.Runtime.stats() do
      %{files: 0, cursors: 0} ->
        :ok

      stats when attempts == 0 ->
        flunk("still open: #{inspect(Map.take(stats, [:files, :cursors]))}")

      _ ->
        Process.sleep(20)
        assert_released(attempts - 1)
    end
  end
end
