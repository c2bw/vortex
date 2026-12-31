Code.require_file("../support/s3_server.exs", __DIR__)

defmodule Vortex.UploadTest do
  # Uploads to an S3 server in this VM. The emulator in `scripts/s3_emulator.py` checks more.
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Storage}
  alias Vortex.Test.S3Server

  @mib 1024 * 1024
  @part 5 * @mib
  @limits [max_rows: 10_000_000, max_bytes: 64 * @mib]

  setup do
    server = S3Server.start()
    on_exit(fn -> S3Server.stop(server) end)
    %{server: server, client: S3Server.client(server)}
  end

  defp numbers(bytes), do: Array.from_buffer!(:crypto.strong_rand_bytes(bytes), :i64)

  defp write(client, key, array, opts \\ []) do
    defaults = [compression: :none, multipart_threshold: 0, part_size: @part]
    opts = Keyword.merge(defaults, opts)
    Storage.write(client, key, array, opts)
  end

  defp settled(server) do
    Enum.find_value(1..500, fn _ ->
      states = for {_, upload} <- S3Server.uploads(server), do: upload.state
      if :open in states, do: Process.sleep(10) && nil, else: states
    end)
  end

  describe "a multipart upload" do
    test "sends several parts at once and keeps their order", %{server: server, client: client} do
      array = numbers(33 * @mib)

      # Earlier parts take longer, so they are answered last.
      S3Server.fault(server, fn
        %{kind: :part, query: %{"partNumber" => part}} ->
          {:wait, max(50, 400 - 100 * String.to_integer(part))}

        _ ->
          nil
      end)

      for {opts, most} <- [{[], 4}, {[upload_concurrency: 2], 2}, {[upload_concurrency: 1], 1}] do
        S3Server.reset(server)
        key = "parts-#{most}.vortex"
        assert {:ok, summary} = write(client, key, array, opts)
        assert summary.upload_buffer_bytes == most * @part
        assert summary.staged_bytes == summary.bytes

        assert %{part: ^most, bytes: held} = S3Server.most(server)
        assert held <= summary.upload_buffer_bytes
        sizes = for %{kind: :part} = request <- S3Server.log(server), do: request.size
        assert length(sizes) == 7 and Enum.sum(sizes) == summary.bytes

        read = Vortex.read!(Storage.object(client, key), @limits)
        assert Array.to_buffer!(read, @limits) == Array.to_buffer!(array, @limits)
      end

      # No more is in memory than the object has.
      assert {:ok, %{bytes: bytes, upload_buffer_bytes: bytes}} =
               write(client, "one.vortex", numbers(8), upload_concurrency: 16)

      assert {:ok, %{pending_multipart_uploads: 0}} = Storage.stats(client)
    end

    test "is aborted when a part fails, times out or loses its owner", context do
      %{server: server, client: client} = context
      array = numbers(22 * @mib)
      {:ok, _} = write(client, "a.vortex", numbers(8))
      before = S3Server.objects(server)

      S3Server.fault(server, fn
        %{kind: :part, query: %{"partNumber" => "3"}} -> {:reply, "500 Internal Server Error", []}
        %{kind: :part} -> {:wait, 100}
        _ -> nil
      end)

      assert {:error, %Error{code: :io}} = write(client, "a.vortex", array, overwrite: true)
      assert [:completed, :aborted] = settled(server)

      S3Server.fault(server, &if(&1.kind == :part, do: {:wait, 3_000}))

      assert {:error, %Error{code: :timeout}} =
               write(client, "a.vortex", array, overwrite: true, timeout: 1_000)

      assert [:completed, :aborted, :aborted] = settled(server)

      S3Server.reset(server)

      {owner, monitor} =
        spawn_monitor(fn -> write(client, "a.vortex", array, overwrite: true) end)

      assert Enum.any?(1..500, fn _ ->
               S3Server.most(server)[:part] || Process.sleep(10) == nil
             end)

      Process.exit(owner, :kill)
      assert_receive {:DOWN, ^monitor, _, _, :killed}
      assert [:completed, :aborted, :aborted, :aborted] = settled(server)

      refute Enum.any?(S3Server.log(server), &(&1.kind == :complete))
      assert S3Server.objects(server) == before
      assert {:ok, %{multipart_cleanup_failures: 0}} = Storage.stats(client)
    end

    test "checks its options", %{client: client} do
      for bad <- [0, 17, 1.5, :many] do
        assert_raise ArgumentError, ~r/upload_concurrency/, fn ->
          write(client, "a.vortex", numbers(8), upload_concurrency: bad)
        end
      end

      # Large parts are sent one at a time unless asked, as each takes as much as a single request.
      size = 40 * @mib

      assert {:ok, %{upload_buffer_bytes: ^size}} =
               write(client, "large.vortex", numbers(50 * @mib), part_size: size)
    end
  end
end
