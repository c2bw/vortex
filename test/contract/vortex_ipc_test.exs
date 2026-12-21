defmodule Vortex.VortexIPCTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, IPC, Native}
  import Vortex.Expr

  @schema [
    {"id", :u64},
    {"name", {:nullable, :utf8}},
    {"tags", {:nullable, {:list, {:nullable, :i32}}}},
    {"price", {:nullable, {:decimal, 12, 2}}},
    {"point", {:nullable, {:struct, [{"x", :f64}, {"y", {:nullable, :f64}}]}}}
  ]

  setup do
    dir =
      Path.join(System.tmp_dir!(), "vortex-vipc-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    rows =
      for id <- 0..4_999 do
        %{
          "id" => id,
          "name" => if(rem(id, 13) == 0, do: nil, else: "név-#{rem(id, 97)}"),
          "tags" => if(rem(id, 7) == 0, do: nil, else: [rem(id, 3), nil, id]),
          "price" => if(rem(id, 11) == 0, do: nil, else: id * 7 - 3),
          "point" => if(rem(id, 17) == 0, do: nil, else: %{"x" => id / 3, "y" => nil})
        }
      end

    columns = for {name, _} <- @schema, do: {name, Enum.map(rows, & &1[name])}
    array = Array.from_columns!(columns, schema: @schema)
    path = Path.join(dir, "rows.vortex")
    :ok = Vortex.write(path, array, chunk_rows: 1_000)
    %{dir: dir, rows: rows, array: array, path: path}
  end

  defp multi_batch(path) do
    Vortex.with_file!(path, fn file ->
      file |> Vortex.scan() |> IPC.to_stream!(batch_size: 1_000) |> Enum.to_list()
    end)
  end

  test "H5 multi-batch scan streams round-trip with dtype propagation", %{path: path, rows: rows} do
    [dtype_message | batches] = parts = multi_batch(path)
    assert length(batches) >= 5

    decoded = IPC.from_stream!(Enum.join(parts))
    assert Array.dtype(decoded) == Vortex.open!(path).dtype
    assert Array.to_list!(decoded, structs: false) == rows

    # A stream holding only the DType message decodes to an empty array of that dtype.
    empty = IPC.from_stream!(dtype_message)
    assert Array.length(empty) == 0
    assert Array.dtype(empty) == Array.dtype(decoded)
  end

  test "H5 decoding accepts any fragmentation, including split length prefixes", %{path: path} do
    [dtype_message, first | _] = parts = multi_batch(path)
    stream = Enum.join(parts)
    expected = stream |> IPC.from_stream!() |> Array.to_list!()
    head = dtype_message <> first
    head_expected = head |> IPC.from_stream!() |> Array.to_list!()
    assert length(head_expected) == 1_000

    # Byte-sized pieces split every length prefix and header; run them on two messages.
    for sizes <- [[1], [2], [3], [5]] do
      assert head |> split(sizes) |> IPC.from_stream!() |> Array.to_list!() == head_expected
    end

    :rand.seed(:exsss, {5, 5, 5})

    for sizes <- [[4_093], Enum.map(1..64, fn _ -> :rand.uniform(700) end)] do
      batches = stream |> split(sizes) |> IPC.stream_from!() |> Enum.to_list()
      assert Enum.flat_map(batches, &Array.to_list!/1) == expected
    end
  end

  test "H5 early halt stops pulling input", %{path: path} do
    [dtype_message, first | _] = multi_batch(path)
    parent = self()

    input =
      Stream.concat(
        [dtype_message, first],
        Stream.repeatedly(fn ->
          send(parent, :pulled_past_first_batch)
          "garbage"
        end)
      )

    assert [batch] = input |> IPC.stream_from!() |> Enum.take(1)
    assert Array.length(batch) == 1_000
    refute_received :pulled_past_first_batch
  end

  test "H5 invalid, truncated and oversized input fail with typed errors", %{path: path} do
    [dtype_message, first, second | _] = multi_batch(path)
    stream = dtype_message <> first <> second

    assert {:error, %Error{code: :invalid_format}} =
             IPC.from_stream(binary_part(stream, 0, byte_size(stream) - 1))

    assert {:error, %Error{code: :invalid_format}} =
             IPC.from_stream(binary_part(stream, 0, byte_size(dtype_message) + 2))

    assert {:error, %Error{code: :invalid_format}} = IPC.from_stream(<<>>)
    assert {:error, %Error{code: :invalid_format}} = IPC.from_stream(first)

    assert {:error, %Error{code: :invalid_format}} =
             IPC.from_stream(dtype_message <> dtype_message)

    assert {:error, %Error{code: :invalid_format}} =
             IPC.from_stream(<<64::little-32>> <> :binary.copy(<<0xAB>>, 64))

    # A ~4 GiB declaration is refused after its 4-byte prefix, before buffering.
    assert {:error, %Error{code: :resource_limit}} =
             IPC.from_stream(<<0xFFFF_FFF0::little-32, 0::64>>)

    assert {:error, %Error{code: :resource_limit}} =
             IPC.from_stream(stream, max_message_bytes: 64)

    assert {:error, %Error{code: :resource_limit}} = IPC.from_stream(stream, max_rows: 1_500)

    # Every truncation point of a two-batch stream either fails or, at a message boundary,
    # yields only complete batches.
    boundaries = [byte_size(dtype_message), byte_size(dtype_message <> first), byte_size(stream)]

    for cut <- 0..byte_size(stream)//97 do
      result = IPC.from_stream(binary_part(stream, 0, cut))

      if cut in boundaries do
        assert {:ok, _} = result
      else
        assert {:error, %Error{code: code}} = result
        assert code in [:invalid_format, :resource_limit]
      end
    end

    assert_raise Error, fn -> [first, "x"] |> IPC.stream_from!() |> Enum.to_list() end
    assert {:ok, 0} = Native.active_jobs()
  end

  test "H5 encodings are kept on the wire and lazy results are executed", %{path: path} do
    stored = Vortex.read!(path)
    [dtype_message, batch] = IPC.to_stream!(stored) |> Enum.to_list()
    decoded = IPC.from_stream!(dtype_message <> batch)
    names = fn array -> Array.encoding(Array.child!(array, "name")) end
    assert names.(decoded) == names.(stored)
    assert Array.to_list!(decoded) == Array.to_list!(stored)

    lazy = Array.evaluate!(stored, add(col("id"), lit(1, :u64)))
    decoded = lazy |> IPC.to_stream!() |> Enum.join() |> IPC.from_stream!()
    assert Array.to_list!(decoded) == Enum.map(1..5_000, & &1)
  end

  @tag :interop
  test "H5 exchange with the upstream Python producer and consumer", %{dir: dir, path: path} do
    python = System.get_env("VORTEX_PYTHON") || flunk("set VORTEX_PYTHON")

    produce = """
    import sys, decimal, pyarrow as pa, vortex
    from vortex._lib.serde import encode_ipc_array_buffers
    def batch(start, n):
        return vortex.array(pa.table({
            "id": pa.array(range(start, start + n), pa.uint64()),
            "name": pa.array([None if i % 4 == 0 else f"py-{i}" for i in range(start, start + n)], pa.utf8()),
            "price": pa.array([decimal.Decimal(i) / 100 for i in range(start, start + n)], pa.decimal128(12, 2)),
        }))
    dtype = None
    with open(sys.argv[1], "wb") as out:
        for start, n in [(0, 3), (3, 0), (3, 1000)]:
            arr, dt = encode_ipc_array_buffers(batch(start, n))
            if dtype is None:
                dtype = b"".join(dt)
                out.write(dtype)
            assert b"".join(dt) == dtype
            out.write(b"".join(arr))
    """

    py_stream = Path.join(dir, "python.vipc")
    assert {_, 0} = System.cmd(python, ["-I", "-c", produce, py_stream])

    batches = py_stream |> File.read!() |> IPC.stream_from!() |> Enum.to_list()
    assert Enum.map(batches, &Array.length/1) == [3, 0, 1000]
    values = Enum.flat_map(batches, &Array.to_list!/1)
    assert Enum.map(values, & &1["id"]) == Enum.to_list(0..1002)
    assert Enum.at(values, 4)["name"] == nil and Enum.at(values, 5)["name"] == "py-5"
    assert Enum.at(values, 1002)["price"] == Decimal.new("10.02")

    # Elixir producer, Python consumer: each Array message with the stream's DType message.
    [dtype_message | messages] = multi_batch(path)
    File.write!(Path.join(dir, "dtype.bin"), dtype_message)

    for {message, index} <- Enum.with_index(messages),
        do: File.write!(Path.join(dir, "batch-#{index}.bin"), message)

    consume = """
    import sys, glob, os, json
    from vortex._lib.serde import decode_ipc_array
    d = sys.argv[1]
    dtype = open(os.path.join(d, "dtype.bin"), "rb").read()
    ids, names, tags = [], 0, 0
    for i in range(len(glob.glob(os.path.join(d, "batch-*.bin")))):
        t = decode_ipc_array(open(os.path.join(d, f"batch-{i}.bin"), "rb").read(), dtype).to_arrow_table()
        ids += t.column("id").to_pylist()
        names += t.column("name").null_count
        tags += sum(len(x) for x in t.column("tags").to_pylist() if x is not None)
    print(json.dumps({"ids": ids == list(range(5000)), "null_names": names, "tag_values": tags}))
    """

    assert {json, 0} = System.cmd(python, ["-I", "-c", consume, dir])

    assert %{"ids" => true, "null_names" => 385, "tag_values" => 12_855} = Jason.decode!(json)
  end

  defp split(binary, sizes), do: split(binary, Stream.cycle(sizes) |> Enum.take(1_000_000), [])
  defp split(<<>>, _, acc), do: Enum.reverse(acc)

  defp split(binary, [size | sizes], acc) do
    take = min(size, byte_size(binary))
    <<chunk::binary-size(^take), rest::binary>> = binary
    split(rest, sizes, [chunk | acc])
  end
end
