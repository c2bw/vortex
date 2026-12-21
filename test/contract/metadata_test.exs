defmodule Vortex.MetadataTest do
  use ExUnit.Case, async: true

  alias Vortex.{Array, Error}

  @moduletag :tmp_dir

  test "metadata comes back from files and from memory", %{tmp_dir: dir} do
    path = Path.join(dir, "a.vortex")
    big = :crypto.strong_rand_bytes(300_000)
    metadata = %{"empty" => "", source: "sensor é", big: big}
    :ok = Vortex.write(path, [id: 1..3], metadata: metadata)
    expected = %{"source" => "sensor é", "big" => big, "empty" => ""}

    file = Vortex.open!(path)
    assert Vortex.metadata(file) == {:ok, expected}
    assert Vortex.count!(file) == 3
    assert {:error, %Error{code: :resource_limit}} = Vortex.metadata(file, max_bytes: 1000)
    Vortex.close(file)
    assert {:error, %Error{code: :closed}} = Vortex.metadata(file)

    bytes = Array.to_binary!(Array.from_list!([1]), metadata: [v: "1"], compression: :compact)
    assert Vortex.with_file!({:binary, bytes}, &Vortex.metadata!/1) == %{"v" => "1"}
    :ok = Vortex.write(path, [id: 1..3], overwrite: true)
    assert Vortex.with_file!(path, &Vortex.metadata!/1) == %{}
  end

  test "every file of a partitioned write has it", %{tmp_dir: dir} do
    :ok = Vortex.write(dir, [id: 1..2, k: 1..2], partition_by: :k, metadata: [by: "me"])

    for path <- Path.wildcard(dir <> "/*/*.vortex"),
        do: assert(Vortex.with_file!(path, &Vortex.metadata!/1) == %{"by" => "me"})
  end

  test "bad metadata is refused before writing", %{tmp_dir: dir} do
    path = Path.join(dir, "b.vortex")

    for metadata <- [
          [a: 1],
          %{"" => "x"},
          %{String.duplicate("k", 65) => "x"},
          Map.new(1..17, &{"k#{&1}", ""}),
          "text"
        ] do
      assert_raise ArgumentError, fn -> Vortex.write(path, [id: [1]], metadata: metadata) end
    end

    refute File.exists?(path)
  end
end
