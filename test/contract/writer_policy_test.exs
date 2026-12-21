defmodule Vortex.WriterPolicyTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Writer}

  setup do
    dir =
      Path.join(System.tmp_dir!(), "vortex-policy-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    ids = Enum.to_list(0..4_999)

    table =
      Array.from_columns!(
        [
          {"id", ids},
          {"text", Enum.map(ids, &"value-#{rem(&1, 9)}-#{String.duplicate("y", 64)}")},
          {"maybe", Enum.map(ids, &if(rem(&1, 3) == 0, do: nil, else: &1))}
        ],
        schema: [{"id", :u64}, {"text", :utf8}, {"maybe", {:nullable, :i64}}]
      )

    %{dir: dir, table: table}
  end

  defp staging(dir), do: Path.wildcard(Path.join(dir, ".vortex-*"), match_dot: true)

  test "H2 the build advertises its frozen editions and presets" do
    assert %{editions: editions, default_edition: "core2026.08.3", compression: presets} =
             Writer.options()

    assert "core2025.05.0" in editions and "core2026.08.3" in editions
    assert length(editions) == 7
    assert presets == [:default, :compact, :none]
  end

  test "H2 settings apply identically to streaming, single-shot and binary writes",
       %{dir: dir, table: table} do
    expected = Array.to_columns!(table)

    sizes =
      for compression <- [:none, :default, :compact], into: %{} do
        path = Path.join(dir, "#{compression}.vortex")
        batches = [Array.slice!(table, 0, 2_000), Array.slice!(table, 2_000, 3_000)]

        assert {:ok, %{bytes: bytes, edition: "core2025.10.0"}} =
                 Writer.write_stream(path, batches,
                   edition: "core2025.10.0",
                   compression: compression,
                   chunk_rows: 1024
                 )

        assert Array.to_columns!(Vortex.read!(path)) == expected

        single = Path.join(dir, "single-#{compression}.vortex")
        assert :ok = Vortex.write(single, table, compression: compression)
        assert Array.to_columns!(Vortex.read!(single)) == expected

        assert {:ok, binary} = Array.to_binary(table, compression: compression)
        assert Array.to_columns!(Vortex.read!({:binary, binary})) == expected
        {compression, {bytes, File.stat!(single).size, byte_size(binary)}}
      end

    # Presets measurably change layout: canonical > default > compact for every route.
    for route <- 0..2 do
      assert elem(sizes.none, route) > elem(sizes.default, route)
      assert elem(sizes.default, route) > elem(sizes.compact, route)
    end
  end

  test "H2 per-column compression overrides the file preset", %{dir: dir, table: table} do
    base = Path.join(dir, "base.vortex")
    override = Path.join(dir, "override.vortex")
    :ok = Vortex.write(base, table, compression: :compact)

    :ok =
      Vortex.write(override, table, compression: :compact, column_compression: %{"text" => :none})

    assert File.stat!(override).size > File.stat!(base).size
    assert Array.to_columns!(Vortex.read!(override)) == Array.to_columns!(table)

    assert {:error, %Error{code: :schema_mismatch}} =
             Vortex.write(Path.join(dir, "bad.vortex"), table,
               column_compression: %{"nope" => :none}
             )
  end

  test "H2 unsupported combinations are rejected before creating output", %{
    dir: dir,
    table: table
  } do
    path = Path.join(dir, "rejected.vortex")

    assert {:error, %Error{code: :unsupported_operation}} =
             Writer.open(path, [{"id", :u64}], edition: "core2099.01.0")

    assert {:error, %Error{code: :unsupported_operation}} =
             Writer.open(path, [{"id", :u64}], compression: :lz4)

    assert {:error, %Error{code: :unsupported_operation}} =
             Writer.open(path, [{"id", :u64}], column_compression: %{"id" => :lz4})

    assert {:error, %Error{code: :unsupported_operation}} = Array.to_binary(table, edition: "x")
    assert_raise ArgumentError, fn -> Writer.open(path, [{"id", :u64}], column_compression: 1) end
    refute File.exists?(path)
    assert staging(dir) == []
  end

  test "H2 an older edition re-encodes within its own encodings", %{dir: dir, table: table} do
    old = Path.join(dir, "old.vortex")
    new = Path.join(dir, "new.vortex")
    # core2025.05.0 predates the zstd schemes, so :compact cannot use them there.
    {:ok, %{bytes: old_compact}} =
      Writer.write_stream(old, [table], edition: "core2025.05.0", compression: :compact)

    {:ok, %{bytes: new_compact}} = Writer.write_stream(new, [table], compression: :compact)
    assert old_compact > new_compact
    assert Array.to_columns!(Vortex.read!(old)) == Array.to_columns!(table)
  end
end
