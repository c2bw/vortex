defmodule Vortex.CapabilitiesTest do
  use ExUnit.Case, async: false

  import Vortex.Expr
  alias Vortex.{Array, Arrow}

  test "H1 every upstream Tier 0-2 capability maps to an implemented, tested entry" do
    matrix = Vortex.capabilities()
    by_id = Map.new(matrix["capabilities"], &{&1["id"], &1})
    assert length(matrix["upstream_tiers"]) == 12

    for %{"capabilities" => ids} <- matrix["upstream_tiers"], id <- ids do
      assert %{"status" => "implemented", "tested_by" => %{"path" => path}} = by_id[id]
      assert File.exists?(path)
    end

    refute Enum.any?(
             matrix["capabilities"],
             &(&1["class"] == "upstream" and &1["status"] != "implemented")
           )
  end

  test "H1 scan results are consumed as Arrow IPC with filter, projection and limit" do
    dir =
      Path.join(System.tmp_dir!(), "vortex-cap-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    path = Path.join(dir, "events.vortex")

    events =
      Array.from_columns!(
        [{"id", [1, 2, 3, 4]}, {"status", [200, 500, nil, 503]}],
        schema: [{"id", :u64}, {"status", {:nullable, :u16}}]
      )

    :ok = Vortex.write(path, events)

    plan =
      Vortex.open!(path)
      |> Vortex.scan()
      |> Vortex.filter(gte(col("status"), lit(500, :u16)))
      |> Vortex.select(["id"])
      |> Vortex.limit(10)

    bytes = plan |> Arrow.to_ipc_stream!(batch_size: 1) |> Enum.into(<<>>)
    assert %{"id" => [2, 4]} = bytes |> Arrow.from_ipc_stream!() |> Array.to_columns!()

    if python = System.get_env("VORTEX_PYTHON") do
      ipc = Path.join(dir, "scan.arrows")
      File.write!(ipc, bytes)

      code =
        "import sys, pyarrow as pa; t = pa.ipc.open_stream(open(sys.argv[1], 'rb')).read_all(); print(t.column('id').to_pylist(), t.schema.field('id').type)"

      assert {"[2, 4] uint64\n", 0} = System.cmd(python, ["-I", "-c", code, ipc])
    end
  end
end
