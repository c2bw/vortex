defmodule Vortex.R2Test do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Storage}
  alias Vortex.Test.{Barrier, Provider}

  @tag :r2
  test "E3 verifies a disposable Cloudflare R2 object" do
    account = System.fetch_env!("VORTEX_R2_ACCOUNT")
    bucket = System.fetch_env!("VORTEX_R2_BUCKET")
    key = System.fetch_env!("VORTEX_R2_TEST_KEY")
    {:ok, client} = Storage.r2(account, bucket)
    source = Storage.object(client, key)

    array =
      Array.from_columns!([{"id", [1, 2, 3]}, {"value", ["a", "b", "c"]}],
        schema: [{"id", :u64}, {"value", :utf8}]
      )

    assert {:ok, %{bytes: bytes, write_id: id}} =
             Storage.write(client, key, array, multipart_threshold: 0)

    assert {:ok, {:committed, ^bytes}} = Storage.reconcile(client, key, id)

    assert {:error, %Error{code: :already_exists}} =
             Storage.write(client, key, array, multipart_threshold: 0)

    Vortex.with_file!(source, fn file ->
      assert Vortex.row_count(file) == 3
      assert {:ok, sample} = Vortex.take(file, [2, 0, 2])
      assert Array.to_columns!(sample) == %{"id" => [3, 1, 3], "value" => ["c", "a", "c"]}
    end)

    assert {:ok, %{requests: requests, bytes_fetched: bytes}} = Storage.stats(client)
    assert requests >= 4
    assert bytes > 0
    assert :ok = Storage.close(client)
  end

  @tag :r2
  @tag :tmp_dir
  test "O verifies E7, single PUT, genuine multipart and selective reads on R2", %{tmp_dir: dir} do
    prefix = System.fetch_env!("VORTEX_R2_RUN_PREFIX")
    client = live_client()
    e7 = Provider.e7(client, prefix <> "/e7/events.vortex", dir, :r2)
    {payloads, batches, schema} = Provider.large_batches()
    key = prefix <> "/multipart.vortex"
    part = 5 * 1024 * 1024

    assert {:ok, %{rows: 96, bytes: bytes, staged_bytes: staged, upload_buffer_bytes: buffer}} =
             Storage.write_stream(client, key, batches,
               schema: schema,
               compression: :none,
               multipart_threshold: part,
               part_size: part
             )

    assert bytes > 2 * part
    assert staged == bytes
    # By default, all three parts can be in memory at once.
    assert buffer == bytes
    source = Storage.object(client, key)

    results =
      for indices <- [[95, 10, 0, 95], [42, 3, 42], [64, 16, 0]] do
        Task.async(fn ->
          Vortex.with_file!(source, fn file ->
            {:ok, sample} = Vortex.take(file, indices)

            assert Array.to_columns!(sample)["payload"] ==
                     Enum.map(indices, &Enum.at(payloads, &1))
          end)
        end)
      end

    Task.await_many(results, 45_000)

    assert {:ok, %{pending_multipart_uploads: 0, multipart_cleanup_failures: 0}} =
             Storage.stats(client)

    e7_report = Map.put(e7, :key, prefix <> "/e7/events.vortex")

    multipart = %{
      key: key,
      bytes: bytes,
      staged_bytes: staged,
      upload_buffer_bytes: buffer,
      payload_digest: Provider.digest(payloads),
      process_peak_rss_mib: VortexExample.E7.peak_rss_mib()
    }

    File.write!(
      Provider.signal("r2-large.json"),
      Jason.encode!(%{e7: e7_report, multipart: multipart})
    )
  end

  @tag :r2
  test "O single PUT race, unchanged-length replacement, and parked request cancellation" do
    prefix = System.fetch_env!("VORTEX_R2_RUN_PREFIX")
    client = live_client()
    create_key = prefix <> "/single-put.vortex"

    concurrent =
      for value <- [10, 20] do
        Task.async(fn ->
          {value, Storage.write(client, create_key, Array.from_list!([value], dtype: :i64))}
        end)
      end
      |> Task.await_many(30_000)

    assert [{winner, {:ok, _}}] = Enum.filter(concurrent, &match?({_, {:ok, _}}, &1))

    assert [{_, {:error, %Error{code: :already_exists}}}] =
             Enum.filter(concurrent, &match?({_, {:error, _}}, &1))

    assert [^winner] = client |> Storage.object(create_key) |> Vortex.read!() |> Array.to_list!()

    key = prefix <> "/same-length.vortex"
    opts = [compression: :none, chunk_rows: 2048, chunk_bytes: 16_384]
    original = Array.from_columns!([{"id", Enum.to_list(0..65_535)}], schema: [{"id", :u64}])
    replacement = Array.from_columns!([{"id", Enum.to_list(1..65_536)}], schema: [{"id", :u64}])
    assert {:ok, %{bytes: bytes}} = Storage.write(client, key, original, opts)

    Vortex.with_file!(Storage.object(client, key), fn file ->
      on_exit(&Barrier.reset/0)
      Barrier.arm(:first_poll)
      {owner, monitor} = spawn_monitor(fn -> Vortex.take(file, [42_000]) end)
      gate = Barrier.await(:first_poll)
      Process.exit(owner, :kill)
      assert_receive {:DOWN, ^monitor, :process, ^owner, :killed}, 5_000
      assert Provider.await(fn -> Vortex.Native.active_jobs() == {:ok, 0} end)
      Barrier.release(gate)

      assert {:ok, %{bytes: ^bytes}} =
               Storage.write(client, key, replacement, opts ++ [overwrite: true])

      assert {:error, %Error{code: :source_changed}} = Vortex.take(file, [42_000])
    end)

    {:ok, stats} = Storage.stats(client)
    File.write!(Provider.signal("r2-single.json"), Jason.encode!(%{winner: winner, stats: stats}))
  end

  defp live_client do
    {:ok, client} =
      Storage.r2(System.fetch_env!("VORTEX_R2_ACCOUNT"), System.fetch_env!("VORTEX_R2_BUCKET"),
        cache_bytes: 0
      )

    on_exit(fn -> Storage.close(client) end)
    client
  end
end
