defmodule Vortex.ArrowCompressionTest do
  use ExUnit.Case, async: false

  import Bitwise
  alias Vortex.{Array, Arrow, Error}

  @rows 12_000

  setup do
    dir =
      Path.join(System.tmp_dir!(), "vortex-arrowc-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    array =
      Array.from_columns!(
        [
          {"id", Enum.to_list(0..(@rows - 1))},
          {"name",
           Enum.map(0..(@rows - 1), &if(rem(&1, 9) == 0, do: nil, else: "name-#{rem(&1, 5)}"))}
        ],
        schema: [{"id", :u64}, {"name", {:nullable, :utf8}}]
      )

    path = Path.join(dir, "rows.vortex")
    :ok = Vortex.write(path, array, chunk_rows: 4_000)
    %{dir: dir, array: array, path: path, expected: Array.to_list!(array)}
  end

  defp encode(path, compression) do
    Vortex.with_file!(path, fn file ->
      file
      |> Vortex.scan()
      |> Arrow.to_ipc_stream!(batch_size: 4_000, compression: compression)
      |> Enum.join()
    end)
  end

  test "I1 LZ4 and Zstd streams round-trip across batches and fragmentation",
       %{array: array, path: path, expected: expected} do
    plain = encode(path, :none)

    for codec <- [:lz4, :zstd] do
      stream = encode(path, codec)
      assert byte_size(stream) < byte_size(plain), "#{codec} compresses"
      assert stream |> Arrow.from_ipc_stream!() |> Array.to_list!() == expected

      :rand.seed(:exsss, {1, 2, 3})
      pieces = split(stream, fn -> :rand.uniform(500) end)
      batches = pieces |> Arrow.stream_from_ipc!() |> Enum.to_list()
      assert length(batches) == 3
      assert Enum.flat_map(batches, &Array.to_list!/1) == expected

      # Single bytes split every length prefix, header and compressed buffer.
      small =
        array |> Array.slice!(0, 300) |> Arrow.to_ipc_stream!(compression: codec) |> Enum.join()

      decoded = small |> split(fn -> 1 end) |> Arrow.from_ipc_stream!()
      assert Array.to_list!(decoded) == Enum.take(expected, 300)
    end
  end

  test "I1 declared decompressed sizes are bounded before allocation", %{path: path} do
    for codec <- [:lz4, :zstd] do
      stream = encode(path, codec)
      # The id buffer of a 4,000-row batch declares 32,000 decompressed bytes.
      declared = <<32_000::little-signed-64>>
      assert :binary.matches(stream, declared) != []

      replace = fn value -> :binary.replace(stream, declared, <<value::little-signed-64>>) end

      assert {:error, %Error{code: :resource_limit}} = Arrow.from_ipc_stream(replace.(1 <<< 40))

      assert {:error, %Error{code: :resource_limit}} =
               Arrow.from_ipc_stream(replace.(300_000_000))

      assert {:error, %Error{code: :invalid_format}} = Arrow.from_ipc_stream(replace.(-7))

      # A short declaration truncates the decoded buffer; a long one leaves it short.
      for wrong <- [8, 64_000] do
        assert {:error, %Error{code: code}} = Arrow.from_ipc_stream(replace.(wrong))
        assert code in [:invalid_format, :schema_mismatch], "#{codec} #{wrong}"
      end

      assert {:error, %Error{code: :invalid_format}} =
               Arrow.from_ipc_stream(binary_part(stream, 0, byte_size(stream) - 9))
    end
  end

  test "I1 empty typed compressed streams keep their schema and files compress", %{
    dir: dir,
    array: array,
    expected: expected
  } do
    empty = Array.from_columns!([{"id", []}], schema: [{"id", :u64}])

    for codec <- [:lz4, :zstd] do
      bytes = empty |> Arrow.to_ipc_stream!(compression: codec) |> Enum.join()
      decoded = Arrow.from_ipc_stream!(bytes)
      assert Array.length(decoded) == 0 and Array.dtype(decoded) == {:struct, [{"id", :u64}]}

      file = Path.join(dir, "rows-#{codec}.arrow")

      assert :ok =
               Arrow.write_ipc_file(file, array, compression: codec, max_batch_bytes: 1 <<< 20)

      assert file |> Arrow.read_ipc_file() |> elem(1) |> Array.to_list!() == expected
    end

    assert_raise ArgumentError, fn -> Arrow.to_ipc_stream!(array, compression: :snappy) end
  end

  @tag :interop
  test "I1 PyArrow compressed dictionary replacement and delta streams decode; PyArrow reads ours",
       %{dir: dir, path: path, expected: expected} do
    python = System.get_env("VORTEX_PYTHON") || flunk("set VORTEX_PYTHON")

    produce = """
    import sys, json, pyarrow as pa
    out = sys.argv[1]
    schema = pa.schema([("id", pa.uint32()), ("tag", pa.dictionary(pa.int32(), pa.utf8()))])
    def batch(start, words):
        ids = list(range(start, start + 3000))
        tags = pa.DictionaryArray.from_arrays(pa.array([i % len(words) if i % 7 else None for i in ids], pa.int32()), pa.array(words))
        return pa.record_batch([pa.array(ids, pa.uint32()), tags], schema=schema)
    batches = [batch(0, ["a", "b"]), batch(3000, ["a", "b", "c"]), batch(6000, ["x", "y"])]
    expected = []
    for b in batches:
        expected += b.to_pylist()
    for codec in ["lz4", "zstd"]:
        for deltas in [True, False]:
            sink = pa.BufferOutputStream()
            options = pa.ipc.IpcWriteOptions(compression=codec, emit_dictionary_deltas=deltas)
            with pa.ipc.new_stream(sink, schema, options=options) as w:
                for b in batches:
                    w.write_batch(b)
            open(f"{out}/{codec}-{'delta' if deltas else 'replace'}.arrows", "wb").write(sink.getvalue().to_pybytes())
    json.dump(expected, open(f"{out}/expected.json", "w"))
    """

    assert {_, 0} = System.cmd(python, ["-I", "-c", produce, dir])
    reference = dir |> Path.join("expected.json") |> File.read!() |> Jason.decode!()

    for codec <- ~w(lz4 zstd), mode <- ~w(delta replace) do
      bytes = File.read!(Path.join(dir, "#{codec}-#{mode}.arrows"))
      rows = bytes |> split(fn -> 777 end) |> Arrow.from_ipc_stream!() |> Array.to_list!()
      assert rows == reference, "#{codec} #{mode}"
    end

    for codec <- [:lz4, :zstd] do
      File.write!(Path.join(dir, "elixir-#{codec}.arrows"), encode(path, codec))
    end

    File.write!(Path.join(dir, "elixir-expected.json"), Jason.encode!(expected))

    verify = """
    import sys, json, pyarrow as pa
    d = sys.argv[1]
    expected = json.load(open(f"{d}/elixir-expected.json"))
    for codec in ["lz4", "zstd"]:
        reader = pa.ipc.open_stream(open(f"{d}/elixir-{codec}.arrows", "rb").read())
        rows = reader.read_all().to_pylist()
        assert rows == expected, codec
    print("ok")
    """

    assert {"ok\n", 0} = System.cmd(python, ["-I", "-c", verify, dir])
  end

  defp split(binary, size), do: split(binary, size, [])
  defp split(<<>>, _, acc), do: Enum.reverse(acc)

  defp split(binary, size, acc) do
    take = min(size.(), byte_size(binary))
    <<chunk::binary-size(^take), rest::binary>> = binary
    split(rest, size, [chunk | acc])
  end
end
