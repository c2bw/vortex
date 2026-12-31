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

    test "fails in time when an error stalls in its body", %{server: server} do
      client = S3Server.client(server, request_timeout: 500)

      S3Server.fault(
        server,
        &if(&1.kind in [:put, :part], do: {:stall, "500 Internal Server Error"})
      )

      for {opts, code} <- [{[], :io}, {[multipart_threshold: @part], :commit_unknown}] do
        started = System.monotonic_time(:millisecond)

        assert {:error, %Error{code: ^code}} =
                 write(client, "a.vortex", numbers(8), [timeout: 10_000] ++ opts)

        assert System.monotonic_time(:millisecond) - started < 5_000
      end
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

  describe "partition_by" do
    setup %{server: server, client: client} do
      %{
        destination: {:object, client, "set"},
        keys: fn -> server |> S3Server.objects() |> Map.keys() |> Enum.sort() end
      }
    end

    test "uploads several files at once", %{server: server, client: client} = context do
      S3Server.fault(server, &if(&1.kind == :put, do: {:wait, 50}))
      rows = for id <- 1..2_000, do: %{"id" => id, "k" => rem(id, 40)}
      assert :ok = Vortex.write(context.destination, Array.from_rows!(rows), partition_by: :k)
      assert length(context.keys.()) == 40
      assert S3Server.most(server).put in 2..8

      for k <- [0, 17, 39] do
        read = Vortex.read!(Storage.object(client, "set/k=#{k}/part-0.vortex"))
        assert Array.to_columns!(read) == %{"id" => for(%{"id" => id, "k" => ^k} <- rows, do: id)}
      end

      assert %{storage_clients: _, active_jobs: 0} = Vortex.Runtime.stats()
    end

    test "gives each file its time on a shared connection", %{server: server} = context do
      S3Server.fault(server, shared_link())

      # Each takes about 200 ms alone and 1.6 s beside the others.
      batch =
        Array.from_columns!(
          a: numbers(16 * @mib),
          k: Array.from_buffer!(keys(8, 16 * @mib), :i64)
        )

      opts = [partition_by: :k, compression: :none, timeout: 1_000]
      assert :ok = Vortex.write(context.destination, batch, opts)
      assert length(context.keys.()) == 8

      # Files in parts are sent one by one.
      S3Server.reset(server)
      opts = [multipart_threshold: 0, part_size: @part, overwrite: true] ++ opts
      batch = Array.slice!(batch, 0, div(Array.length(batch), 2))
      assert :ok = Vortex.write(context.destination, batch, opts)

      steps = for %{kind: kind} <- S3Server.log(server), kind in [:create, :complete], do: kind
      assert steps == List.flatten(List.duplicate([:create, :complete], 8))

      # The limit of the client for each request allows for its other uploads as well.
      client = S3Server.client(server, request_timeout: 1_000)
      batch = numbers(20 * @mib)
      assert {:ok, _} = write(client, "parts.vortex", batch, timeout: 10_000)

      S3Server.fault(server, &if(&1.kind in [:put, :part], do: {:wait, 5_000}))

      assert {:error, %Error{code: :io}} =
               write(client, "parts.vortex", numbers(8), overwrite: true)
    end

    test "reports each request once", %{server: server} = context do
      S3Server.fault(server, &if(&1.kind == :put, do: {:wait, 30}))
      parent = self()
      id = {__MODULE__, :transfers}

      :telemetry.attach(
        id,
        [:vortex, :storage, :transfer],
        &__MODULE__.transferred/4,
        parent
      )

      on_exit(fn -> :telemetry.detach(id) end)
      assert :ok = Vortex.write(context.destination, [id: 1..16, k: 1..16], partition_by: :k)

      attempts =
        Stream.repeatedly(fn ->
          receive do
            {:transfer, ^parent, %{attempts: count}, %{operation: :write, outcome: :ok}} -> count
          after
            0 -> nil
          end
        end)
        |> Enum.take_while(& &1)

      assert Enum.sum(attempts) == length(S3Server.log(server))
      assert S3Server.most(server).put > 1
    end

    test "keeps the memory of its uploads bounded", %{server: server} = context do
      S3Server.fault(server, &if(&1.kind in [:put, :part], do: {:wait, 100}))
      column = numbers(48 * @mib)

      batch =
        Array.from_columns!(a: column, b: column, k: Array.from_buffer!(keys(6, 48 * @mib), :i64))

      for {opts, most} <- [
            {[], 64 * @mib},
            {[multipart_threshold: 0, part_size: @part, upload_concurrency: 8], 64 * @mib}
          ] do
        S3Server.reset(server)
        opts = [partition_by: :k, compression: :none, overwrite: true] ++ opts
        assert :ok = Vortex.write(context.destination, batch, opts)
        assert length(context.keys.()) == 6
        assert S3Server.most(server).bytes in (11 * @mib)..most
      end
    end

    test "reports the first file that fails and those that stay", %{server: server} = context do
      S3Server.fault(server, fn
        %{kind: :put, key: "set/k=3" <> _} -> {:reply, "403 Forbidden", []}
        %{kind: :put, key: "set/k=2" <> _} -> {:reply, "403 Forbidden", []}
        %{kind: :put, key: "set/k=1" <> _} -> {:wait, 100}
        _ -> nil
      end)

      assert {:error, %Error{code: :permission_denied, source: "set/k=2/part-0.vortex"} = error} =
               Vortex.write(context.destination, [id: 1..9, k: 1..9], partition_by: :k)

      assert "set/k=1/part-0.vortex" in error.details.remaining
      assert error.details.remaining == context.keys.()
    end

    @tag :tmp_dir
    test "stops when its owner exits", %{server: server, tmp_dir: dir} = context do
      S3Server.fault(server, &if(&1.kind == :put, do: {:wait, 300}))

      {owner, monitor} =
        spawn_monitor(fn ->
          opts = [partition_by: :k, staging_dir: dir]
          Vortex.write(context.destination, [id: 1..40, k: 1..40], opts)
        end)

      assert Enum.any?(1..500, fn _ -> S3Server.most(server)[:put] || Process.sleep(10) == nil end)

      Process.exit(owner, :kill)
      assert_receive {:DOWN, ^monitor, _, _, :killed}
      Process.sleep(1_000)
      sent = length(S3Server.log(server))
      assert sent <= 16
      Process.sleep(400)
      assert length(S3Server.log(server)) == sent
      assert Vortex.Runtime.stats().active_jobs == 0
    end
  end

  def transferred(_event, measured, metadata, parent),
    do: send(parent, {:transfer, self(), measured, metadata})

  # About 9 MB/s for all uploads together.
  defp shared_link do
    {:ok, link} = Agent.start_link(fn -> nil end)

    fn request ->
      if request.kind in [:put, :part] do
        for _ <- 1..div(request.size, 100_000)//1,
            do: Agent.get(link, fn _ -> Process.sleep(10) end, :infinity)
      end

      nil
    end
  end

  # The numbers from 0 to `count` - 1 in turn, as 64-bit integers.
  defp keys(count, bytes),
    do:
      for(k <- 0..(count - 1), into: "", do: <<k::64-little>>)
      |> :binary.copy(div(bytes, 8 * count))
end
