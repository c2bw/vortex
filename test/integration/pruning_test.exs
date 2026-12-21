defmodule Vortex.PruningTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Storage}
  alias Vortex.Test.RangeServer
  import Vortex.Expr

  test "C2 projection and selective predicates reduce remote bytes against a full scan" do
    count = 32_768
    ids = Enum.to_list(0..(count - 1))
    :rand.seed(:exsss, {22, 12, 20})

    array =
      Array.from_columns!(
        [
          {"id", Enum.map(ids, fn _ -> :rand.uniform(1_152_921_504_606_846_976) end)},
          {"status", Enum.map(ids, &if(&1 >= count - 1024, do: 503, else: 200))},
          {"payload", Enum.map(ids, fn _ -> :rand.bytes(128) end)}
        ],
        schema: [{"id", :u64}, {"status", :u16}, {"payload", :binary}]
      )

    directory =
      Path.join(
        System.tmp_dir!(),
        "vortex-pruning-#{Base.encode16(:crypto.strong_rand_bytes(6))}"
      )

    File.mkdir!(directory)
    on_exit(fn -> File.rm_rf!(directory) end)
    path = Path.join(directory, "sorted.vortex")
    assert :ok = Vortex.write(path, array, chunk_rows: 1024, chunk_bytes: 64 * 1024)
    server = RangeServer.start(File.read!(path))
    on_exit(fn -> RangeServer.stop(server) end)
    endpoint = elem(server, 3)

    scan = fn builder ->
      {:ok, client} = Storage.new(endpoint: endpoint, allow_http: true, cache_bytes: 0)
      source = Storage.object(client, "sorted.vortex")

      size =
        Vortex.with_file!(source, fn file ->
          file |> Vortex.scan() |> builder.() |> Vortex.collect!() |> Array.length()
        end)

      {:ok, %{bytes_fetched: bytes}} = Storage.stats(client)
      :ok = Storage.close(client)
      {size, bytes}
    end

    assert {^count, full} = scan.(fn plan -> plan end)
    assert {^count, projected} = scan.(fn plan -> Vortex.select(plan, ["id"]) end)

    assert {1024, selective} =
             scan.(fn plan ->
               plan |> Vortex.filter(gte(col("status"), lit(500, :u16))) |> Vortex.select(["id"])
             end)

    assert selective < projected
    assert projected < full

    if System.get_env("VORTEX_MEASURE") do
      IO.inspect(%{full: full, projection: projected, selective: selective},
        label: "validated HTTP bytes"
      )
    end
  end
end
