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

  describe "a batch that is a part of a block" do
    @describetag :tmp_dir

    # Every value names its row, so that a message shows whose text it holds.
    defp marked(rows) do
      text = &"<#{&1}>#{String.duplicate("x", 5 + rem(&1, 40))}"

      Array.from_columns!(
        [
          {"text", Enum.map(rows, text)},
          {"null", Enum.map(rows, &if(rem(&1, 3) == 0, do: nil, else: text.(&1)))},
          {"list",
           Enum.map(rows, fn row ->
             if rem(row, 5) > 0, do: List.duplicate(text.(row), rem(row, 4))
           end)},
          {"pair", Enum.map(rows, &[text.(&1), nil])},
          {"inner", Enum.map(rows, &%{"bytes" => text.(&1), "id" => &1})}
        ],
        schema: [
          {"text", :utf8},
          {"null", {:nullable, :utf8}},
          {"list", {:nullable, {:list, :utf8}}},
          {"pair", {:fixed_size_list, {:nullable, :utf8}, 2}},
          {"inner", {:struct, [{"bytes", :binary}, {"id", :i64}]}}
        ]
      )
    end

    defp marks(message) do
      ~r/<(\d+)>/
      |> Regex.scan(message, capture: :all_but_first)
      |> MapSet.new(fn [row] -> String.to_integer(row) end)
    end

    test "holds the text of its own rows only", %{tmp_dir: dir} do
      table = marked(1..6_000)
      expected = Array.to_rows!(table)
      path = Path.join(dir, "marked.vortex")
      :ok = Vortex.write(path, table, compression: :none)

      Vortex.with_file!(path, fn file ->
        for size <- [100, 700, 2_500, 6_000] do
          plan = Vortex.scan(file)
          rows = Enum.chunk_every(1..6_000, size) |> Enum.map(&MapSet.new/1)

          [_dtype | messages] = parts = plan |> IPC.to_stream!(batch_size: size) |> Enum.to_list()
          assert Enum.map(messages, &marks/1) == rows
          assert parts |> Enum.join() |> IPC.from_stream!() |> Array.to_rows!() == expected

          parts = plan |> Vortex.Arrow.to_ipc_stream!(batch_size: size) |> Enum.to_list()
          assert for(part <- parts, marks(part) != MapSet.new(), do: marks(part)) == rows
          read = parts |> Enum.join() |> Vortex.Arrow.from_ipc_stream!()
          assert Array.to_rows!(read) == expected
        end
      end)

      # Slices of an array, also without any row or without any text.
      for {offset, count} <- [{0, 10}, {1_234, 777}, {5_990, 10}, {40, 0}, {4, 1}] do
        slice = Array.slice!(table, offset, count)
        own = MapSet.new(1..6_000 |> Enum.slice(offset, count))
        [dtype, message] = slice |> IPC.to_stream!() |> Enum.to_list()
        assert marks(message) == own
        decoded = IPC.from_stream!(dtype <> message)
        assert Array.to_rows!(decoded) == Enum.slice(expected, offset, count)

        arrow = slice |> Vortex.Arrow.to_ipc_stream!() |> Enum.join()
        assert marks(arrow) == own

        assert arrow |> Vortex.Arrow.from_ipc_stream!() |> Array.to_rows!() ==
                 Enum.slice(expected, offset, count)
      end
    end

    test "is small when its text is compressed", %{tmp_dir: dir} do
      hash = &Base.encode16(:crypto.hash(:sha256, <<&1::32>>))

      columns = [
        unique: Enum.map(1..40_000, hash),
        kind: Enum.map(1..40_000, &hash.(rem(&1, 50)))
      ]

      for {name, values} <- columns, preset <- [:default, :compact] do
        path = Path.join(dir, "#{name}-#{preset}.vortex")
        :ok = Vortex.write(path, [{name, values}], compression: preset)
        whole = Vortex.read!(path)
        [_, all] = whole |> IPC.to_stream!() |> Enum.to_list()

        for count <- [20_000, 2_000] do
          slice = Array.slice!(whole, 7_000, count)
          [dtype, message] = slice |> IPC.to_stream!() |> Enum.to_list()

          assert IPC.from_stream!(dtype <> message) |> Array.to_columns!() ==
                   %{to_string(name) => Enum.slice(values, 7_000, count)}

          # The text as it is takes 64 bytes and a view of 16.
          assert byte_size(message) <= 80 * count + 2_000
          # A dictionary is smaller than the text of the rows, and stays.
          if {name, preset} == {:kind, :default},
            do: assert(byte_size(message) <= byte_size(all) + 2_000)
        end
      end
    end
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
