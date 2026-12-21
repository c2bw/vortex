defmodule Vortex.LayoutTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Storage, Writer}
  alias Vortex.Test.RangeServer

  setup do
    dir =
      Path.join(System.tmp_dir!(), "vortex-layout-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    path = Path.join(dir, "events.vortex")
    ids = Enum.to_list(1..20_000)

    :ok =
      Vortex.write(
        path,
        Array.from_columns!([{"id", ids}, {"s", Enum.map(ids, &"x#{rem(&1, 5)}")}],
          schema: [{"id", :u64}, {"s", :utf8}]
        ),
        chunk_rows: 4096
      )

    %{dir: dir, path: path}
  end

  defp walk(%{children: children} = node), do: [node | Enum.flat_map(children, &walk/1)]

  test "H3 persisted layout exposes segments, statistics and bounded traversal", %{path: path} do
    file = Vortex.open!(path)
    assert {:ok, layout} = Vortex.layout(file)
    assert %{rows: 20_000, edition: :unavailable, truncated: nil} = layout
    assert %{encoding: "vortex.struct", rows: 20_000, name: ""} = layout.layout
    assert Enum.map(layout.layout.children, & &1.name) == ["id", "s"]

    nodes = walk(layout.layout)
    segments = Enum.flat_map(nodes, & &1.segments)
    assert length(segments) == layout.segment_count
    assert Enum.all?(segments, fn {_id, offset, length} -> offset >= 0 and length > 0 end)
    assert Enum.sum(Enum.map(segments, &elem(&1, 2))) == layout.segment_bytes
    assert layout.segment_bytes < File.stat!(path).size
    assert Enum.uniq_by(nodes, & &1.id) == nodes

    assert {"$id", id_stats} = List.keyfind(layout.statistics, "$id", 0)
    assert {_, :exact, 20_000} = Enum.find(id_stats, &match?({"vortex.max()", _, _}, &1))

    assert {:ok, %{truncated: :depth, layout: %{children: []}}} =
             Vortex.layout(file, max_depth: 1)

    assert {:ok, %{truncated: :nodes} = small} = Vortex.layout(file, max_nodes: 2)
    assert length(walk(small.layout)) == 2
    assert_raise ArgumentError, fn -> Vortex.layout(file, max_nodes: 0) end
  end

  test "H3 inspection reads no payload from a counting remote source", %{dir: dir} do
    # Incompressible payload larger than the footer read, so a payload read is visible.
    path = Path.join(dir, "blobs.vortex")
    blobs = for _ <- 1..512, do: :rand.bytes(8192)
    :ok = Vortex.write(path, Array.from_list!(blobs, dtype: :binary), chunk_rows: 64)
    size = File.stat!(path).size

    server = RangeServer.start(File.read!(path))
    on_exit(fn -> RangeServer.stop(server) end)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 0)
    file = Vortex.open!(Storage.object(client, "blobs.vortex"))
    opened = requested(server, size)
    assert opened < size / 4

    assert {:ok, %{segment_bytes: payload}} = Vortex.layout(file)
    assert payload > size / 2
    assert requested(server, size) == opened

    assert Array.length(Vortex.read!(file)) == 512
    # The open's tail read may already cover the last segment.
    assert requested(server, size) >= payload
  end

  defp requested(server, size) do
    server
    |> RangeServer.requests()
    |> Enum.map(fn {_method, _path, headers} ->
      case headers["range"] do
        "bytes=" <> range ->
          case String.split(range, "-") do
            [first, ""] -> size - String.to_integer(first)
            ["", suffix] -> String.to_integer(suffix)
            [first, last] -> String.to_integer(last) - String.to_integer(first) + 1
          end

        nil ->
          0
      end
    end)
    |> Enum.sum()
  end

  describe "H3 extension types" do
    setup do
      storage_dtype =
        {:nullable, {:struct, [{"x", :i32}, {"y", {:nullable, {:list, {:nullable, :i64}}}}]}}

      storage =
        Array.from_list!([%{"x" => 1, "y" => [2, nil]}, nil, %{"x" => 3, "y" => []}],
          dtype: storage_dtype
        )

      %{storage: storage, ext: {:extension, "acme.point", <<1, 2, 3>>, storage_dtype}}
    end

    test "custom logical types keep ID, metadata and nested nullable storage",
         %{dir: dir, storage: storage, ext: ext} do
      assert {:ok, point} = Array.from_storage(storage, ext)
      assert {:nullable, ^ext} = Array.dtype(point)
      assert {:error, %Error{code: :unsupported_type}} = Array.to_list(point)
      assert {:ok, back} = Array.extension_storage(point)
      assert Array.to_list!(back) == Array.to_list!(storage)

      path = Path.join(dir, "points.vortex")
      # The edition does not list acme.point; writing it is an explicit opt-in.
      assert {:error, %Error{code: :unsupported_type}} = Writer.write_stream(path, [point])
      refute File.exists?(path)
      assert {:ok, _} = Writer.write_stream(path, [point], allow_unknown_extensions: true)

      file = Vortex.open!(path)
      assert {:nullable, ^ext} = file.dtype
      read = Vortex.read!(file)
      assert Array.to_list!(Array.extension_storage!(read)) == Array.to_list!(storage)
    end

    test "storage must match the declared storage dtype", %{storage: storage} do
      assert {:error, %Error{code: :schema_mismatch}} =
               Array.from_storage(storage, {:extension, "acme.point", nil, {:list, :i32}})

      assert {:error, %Error{code: :schema_mismatch}} =
               Array.from_storage(storage, {:extension, "", nil, Array.dtype(storage)})

      assert {:error, %Error{code: :unsupported_type}} =
               Array.extension_storage(storage)
    end

    @tag :interop
    test "a registered logical type round-trips through Python", %{dir: dir} do
      python = System.get_env("VORTEX_PYTHON") || flunk("set VORTEX_PYTHON")
      source = Path.join(dir, "uuid.vortex")
      output = Path.join(dir, "uuid-elixir.vortex")

      write = """
      import sys, uuid, pyarrow as pa, vortex
      ids = [uuid.UUID(int=i).bytes for i in (1, 2)] + [None]
      vortex.io.write(pa.table({"u": pa.array(ids, type=pa.uuid())}), sys.argv[1])
      """

      {_, 0} = System.cmd(python, ["-I", "-c", write, source])
      read = Vortex.read!(source)
      u = Array.child!(read, "u")

      assert {:nullable, :uuid} = Array.dtype(u)
      ids = Array.to_list!(u)

      assert ["00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002", nil] =
               ids

      # Rebuild the column in Elixir, then let Python read it.
      rebuilt = Array.from_list!(ids, dtype: {:nullable, :uuid})
      assert {:ok, _} = Writer.write_stream(output, [rebuilt])

      check = """
      import sys, vortex
      a = vortex.open(sys.argv[1]).scan().read_all().to_arrow_array()
      print(a.type, [None if v is None else v.int for v in a.to_pylist()])
      """

      assert {"extension<arrow.uuid> [1, 2, None]\n", 0} =
               System.cmd(python, ["-I", "-c", check, output])
    end
  end
end
