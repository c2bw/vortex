defmodule Vortex.S3MultipartTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Storage, Writer}
  alias Vortex.Test.Provider

  @moduletag :s3
  @multipart [multipart_threshold: 0]

  setup do
    {:ok, client} =
      Storage.new(
        backend: :s3,
        endpoint: System.fetch_env!("VORTEX_S3_ENDPOINT"),
        bucket: System.fetch_env!("VORTEX_S3_BUCKET"),
        region: "us-east-1",
        credentials: {"test", "test"},
        allow_http: true
      )

    on_exit(fn -> Storage.close(client) end)
    %{client: client}
  end

  test "E3 streams several parts, reconciles the receipt and reads the entire file", %{
    client: client
  } do
    # Incompressible values put the second request above the actual 5 MiB part boundary.
    {payloads, batches, schema} = Provider.large_batches()

    key = "multipart/large space + percent% and café.vortex"
    source = Storage.object(client, key)

    assert {:ok,
            %{
              rows: 96,
              bytes: bytes,
              write_id: id,
              staged_bytes: staged,
              upload_buffer_bytes: buffer
            }} =
             Writer.write_stream(source, batches,
               schema: schema,
               compression: :none,
               multipart_threshold: 5 * 1024 * 1024,
               part_size: 5 * 1024 * 1024
             )

    assert bytes > 10 * 1024 * 1024
    assert staged == bytes
    # All three parts can be in memory at once.
    assert buffer == bytes

    File.write!(
      Provider.signal("multipart.json"),
      Jason.encode!(%{
        key: key,
        bytes: bytes,
        staged_bytes: staged,
        upload_buffer_bytes: buffer,
        payload_digest: Provider.digest(payloads),
        process_peak_rss_mib: VortexExample.E7.peak_rss_mib()
      })
    )

    assert {:ok, {:committed, ^bytes}} = Storage.reconcile(client, key, id)
    assert {:ok, :unconfirmed} = Storage.reconcile(client, key, String.duplicate("0", 32))

    array = Vortex.read!(source)
    assert %{"payload" => ^payloads} = Array.to_columns!(array)

    assert {:ok, %{pending_multipart_uploads: 0, multipart_cleanup_failures: 0}} =
             Storage.stats(client)
  end

  test "E3 conditional multipart publication has one winner and overwrite stays explicit", %{
    client: client
  } do
    key = "multipart/race.vortex"
    arrays = Enum.map([10, 20], &Array.from_list!([&1], dtype: :i64))

    results =
      arrays
      |> Enum.map(fn array ->
        Task.async(fn -> Storage.write(client, key, array, @multipart) end)
      end)
      |> Task.await_many(15_000)

    assert [{:error, %Error{code: :already_exists}}, {:ok, %{write_id: first}}] =
             Enum.sort(results)

    assert {:ok, {:committed, _}} = Storage.reconcile(client, key, first)

    replacement = Array.from_list!([99], dtype: :i64)

    assert {:ok, %{write_id: replacement_id}} =
             Storage.write(client, key, replacement, overwrite: true, multipart_threshold: 0)

    assert {:ok, {:committed, _}} = Storage.reconcile(client, key, replacement_id)
    assert {:ok, :unconfirmed} = Storage.reconcile(client, key, first)
    assert [99] = Vortex.read!(Storage.object(client, key)) |> Array.to_list!()
  end

  test "E3 a failed part and an HTTP 200 completion error leave existing bytes intact", %{
    client: client
  } do
    array = Array.from_list!([17], dtype: :i64)

    for fault <- ["failed-part", "embedded-error"] do
      key = "multipart/#{fault}.vortex"
      assert {:ok, %{write_id: old}} = Storage.write(client, key, array)

      result =
        if fault == "failed-part" do
          {_payloads, batches, schema} = Provider.large_batches(64)

          Storage.write_stream(client, key, batches,
            schema: schema,
            overwrite: true,
            multipart_threshold: 0,
            part_size: 5 * 1024 * 1024
          )
        else
          Storage.write(client, key, Array.from_list!([42], dtype: :i64),
            overwrite: true,
            multipart_threshold: 0
          )
        end

      assert {:error, %Error{code: :io}} = result
      assert {:ok, {:committed, _}} = Storage.reconcile(client, key, old)
      assert [17] = Vortex.read!(Storage.object(client, key)) |> Array.to_list!()
    end
  end

  test "E3 ambiguous completion reconciles by metadata and can return a receipt", %{
    client: client
  } do
    array = Array.from_list!([17], dtype: :i64)

    key = "multipart/lost-completion.vortex"
    assert {:ok, %{write_id: id, bytes: bytes}} = Storage.write(client, key, array, @multipart)
    assert {:ok, {:committed, ^bytes}} = Storage.reconcile(client, key, id)

    key = "multipart/lost-and-unavailable.vortex"

    assert {:error, %Error{code: :commit_unknown, details: %{write_id: id}, retryable: false}} =
             Storage.write(client, key, array, @multipart)

    assert {:ok, {:committed, _}} = Storage.reconcile(client, key, id)
    assert [17] = Vortex.read!(Storage.object(client, key)) |> Array.to_list!()
  end

  test "E3 the pre-completion deadline stays a timeout and aborts the upload", %{client: client} do
    key = "multipart/slow-part.vortex"
    array = Array.from_list!([17], dtype: :i64)

    assert {:error, %Error{code: :timeout}} =
             Storage.write(client, key, array, multipart_threshold: 0, timeout: 350)

    assert {:error, %Error{code: :not_found}} = Vortex.open(Storage.object(client, key))
  end

  test "E3 producer exceptions leave the original object unchanged", %{client: client} do
    key = "multipart/producer.vortex"
    array = Array.from_list!([17], dtype: :i64)
    assert {:ok, %{write_id: old}} = Storage.write(client, key, array)
    broken = Stream.concat([array], Stream.map([1], fn _ -> raise "producer failure" end))

    assert_raise RuntimeError, "producer failure", fn ->
      Storage.write_stream(client, key, broken, overwrite: true, multipart_threshold: 0)
    end

    assert {:ok, {:committed, _}} = Storage.reconcile(client, key, old)
  end

  test "E3 the post-completion deadline carries a write receipt", %{client: client} do
    key = "multipart/slow-completion.vortex"
    array = Array.from_list!([17], dtype: :i64)

    assert {:error, %Error{code: :commit_unknown, details: %{write_id: id}}} =
             Storage.write(client, key, array, multipart_threshold: 0, timeout: 350)

    assert {:ok, {:committed, _}} = Storage.reconcile(client, key, id)
  end

  test "E3 owner exit aborts the upload and releases its admission slot", %{client: client} do
    key = "multipart/owner-exit.vortex"
    array = Array.from_list!([17], dtype: :i64)
    {owner, monitor} = spawn_monitor(fn -> Storage.write(client, key, array, @multipart) end)

    assert await_uploads(client, 1)
    Process.exit(owner, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^owner, :killed}
    assert await_uploads(client, 0)
    assert {:ok, %{multipart_cleanup_failures: 0}} = Storage.stats(client)
    assert {:error, %Error{code: :not_found}} = Vortex.open(Storage.object(client, key))
  end

  test "J3 configurable staging_dir, capacity failures, orphan cleanup and peak disk vs RAM", %{
    client: client
  } do
    dir =
      Path.join(
        System.tmp_dir!(),
        "vortex-j3-stage-#{Base.encode16(:crypto.strong_rand_bytes(6))}"
      )

    File.mkdir_p!(dir)
    keep = Path.join(dir, "user-file.dat")
    File.write!(keep, "do-not-delete")

    on_exit(fn ->
      Vortex.Native.test_fault_reset()
      File.rm_rf!(dir)
    end)

    # 1. Missing staging directory fails cleanly before upload.
    array = Array.from_list!([1, 2, 3], dtype: :i64)

    assert {:error, %Error{code: :not_found}} =
             Storage.write(client, "j3/missing-dir.vortex", array,
               staging_dir: Path.join(dir, "does-not-exist")
             )

    # 2. Capacity failure via :max_staging_bytes on both write and write_stream.
    assert {:error, %Error{code: :resource_limit}} =
             Storage.write(client, "j3/cap-write.vortex", array,
               staging_dir: dir,
               max_staging_bytes: 16
             )

    assert {:error, %Error{code: :resource_limit}} =
             Storage.write_stream(client, "j3/cap-stream.vortex", [array],
               staging_dir: dir,
               max_staging_bytes: 16
             )

    assert {:error, %Error{code: :not_found}} =
             Vortex.open(Storage.object(client, "j3/cap-write.vortex"))

    assert {:error, %Error{code: :not_found}} =
             Vortex.open(Storage.object(client, "j3/cap-stream.vortex"))

    # 3. Capacity failure via injected :stage_full (simulated ENOSPC) on write and write_stream.
    Vortex.Native.test_fault_arm(:stage_full)

    assert {:error, %Error{code: :resource_limit}} =
             Storage.write(client, "j3/enospc-write.vortex", array, staging_dir: dir)

    Vortex.Native.test_fault_arm(:stage_full)

    assert {:error, %Error{code: :resource_limit}} =
             Storage.write_stream(client, "j3/enospc-stream.vortex", [array], staging_dir: dir)

    # Owned staging dirs were cleaned up and unrelated file remains untouched.
    assert File.ls!(dir) == ["user-file.dat"]

    # 4. Active stage is never deleted by cleanup_staging, while an orphan IS deleted.
    orphan = Path.join(dir, ".vortex-stage-crashed")
    File.mkdir_p!(orphan)
    File.write!(Path.join(orphan, "object.vortex"), "partial")

    {:ok, {active_stage, active_path}} =
      Vortex.Native.storage_stage(client.reference, "j3/active.vortex", dir)

    try do
      assert String.starts_with?(active_path, dir)
      assert {:ok, %{removed: 1, bytes_reclaimed: 7}} = Storage.cleanup_staging(dir)
      refute File.exists?(orphan)
      assert File.exists?(Path.dirname(active_path))
      assert File.exists?(keep)
    after
      Vortex.Native.storage_stage_close(active_stage)
    end

    assert File.ls!(dir) == ["user-file.dat"]

    # 5. Multipart upload (> 5 MiB) reports peak disk (staged_bytes) and peak upload buffer RAM separately.
    {_payloads, batches, schema} = Provider.large_batches(64)
    part_size = 5 * 1024 * 1024
    key = "j3/multipart-staged.vortex"

    assert {:ok,
            %{
              rows: 64,
              bytes: bytes,
              staged_bytes: staged_bytes,
              upload_buffer_bytes: upload_buffer_bytes
            }} =
             Storage.write_stream(client, key, batches,
               schema: schema,
               staging_dir: dir,
               multipart_threshold: 0,
               part_size: part_size,
               upload_concurrency: 1
             )

    assert bytes > part_size
    assert staged_bytes == bytes
    assert upload_buffer_bytes == part_size
    assert upload_buffer_bytes < staged_bytes
    assert File.ls!(dir) == ["user-file.dat"]

    rss_mib =
      with {:ok, status} <- File.read("/proc/self/status"),
           [_, kb] <- Regex.run(~r/^VmHWM:\s+(\d+) kB$/m, status) do
        Float.round(String.to_integer(kb) / 1024, 1)
      else
        _ -> :unavailable
      end

    IO.puts(
      "\nJ3 multipart staging: peak_disk=#{staged_bytes}B upload_buffer=#{upload_buffer_bytes}B process_VmHWM=#{rss_mib}MiB"
    )
  end

  test "O multipart interruption occurs after a real first part", %{client: client} do
    {_payloads, batches, schema} = Provider.large_batches()
    part_size = 5 * 1024 * 1024

    for scenario <- ["slow-part-2", "owner-exit-part-2"] do
      key = "multipart/#{scenario}.vortex"

      write = fn timeout ->
        Storage.write_stream(client, key, batches,
          schema: schema,
          compression: :none,
          multipart_threshold: part_size,
          part_size: part_size,
          upload_concurrency: 1,
          timeout: timeout
        )
      end

      if scenario == "slow-part-2" do
        request = Task.async(fn -> write.(3_000) end)
        assert Provider.await_signal(scenario)
        assert {:error, %Error{code: :timeout}} = Task.await(request, 10_000)
      else
        {owner, monitor} = spawn_monitor(fn -> write.(15_000) end)
        assert Provider.await_signal(scenario)
        Process.exit(owner, :kill)
        assert_receive {:DOWN, ^monitor, :process, ^owner, :killed}, 5_000
      end

      assert await_uploads(client, 0)
      assert {:ok, %{multipart_cleanup_failures: 0}} = Storage.stats(client)
      assert {:error, %Error{code: :not_found}} = Vortex.open(Storage.object(client, key))
    end
  end

  defp await_uploads(client, expected), do: await_uploads(client, expected, 300)

  defp await_uploads(_client, _expected, 0), do: false

  defp await_uploads(client, expected, remaining) do
    case Storage.stats(client) do
      {:ok, %{pending_multipart_uploads: ^expected}} ->
        true

      _ ->
        Process.sleep(10)
        await_uploads(client, expected, remaining - 1)
    end
  end
end
