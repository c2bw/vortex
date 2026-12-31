defmodule Vortex.StorageTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Storage}
  alias Vortex.Test.RangeServer

  @data Path.expand("../fixtures/gated.vortex", __DIR__)

  @tag :tmp_dir
  test "O E7 projected values match local and HTTP with validated ranges", %{tmp_dir: dir} do
    alias VortexExample.E7
    path = E7.fixture!(dir)
    server = RangeServer.start(File.read!(path))
    on_exit(fn -> RangeServer.stop(server) end)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true)
    on_exit(fn -> Storage.close(client) end)

    local = Vortex.with_file!(path, &E7.run_file/1)
    assert :ok = E7.check!(:local, "digest", local)
    assert ^local = Vortex.with_file!(Storage.object(client, "e7.vortex"), &E7.run_file/1)

    log = RangeServer.request_log(server)
    ranges = Enum.filter(log, &(&1.method == :GET))
    assert length(ranges) > 1
    assert Enum.all?(ranges, &String.starts_with?(&1.headers["range"], "bytes="))
    assert {:ok, %{requests: requests, bytes_fetched: bytes}} = Storage.stats(client)
    assert requests == length(log)
    assert bytes > 0
  end

  setup do
    path =
      Path.join(System.tmp_dir!(), "vortex-ranges-#{Base.encode16(:crypto.strong_rand_bytes(6))}")

    :ok = Vortex.write(path, Vortex.read!(@data), chunk_rows: 2048, chunk_bytes: 16_384)
    bytes = File.read!(path)
    :ok = File.rm(path)
    server = RangeServer.start(bytes)
    on_exit(fn -> RangeServer.stop(server) end)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 0)

    %{
      server: server,
      client: client,
      source: Storage.object(client, "events.vortex"),
      size: byte_size(bytes),
      bytes: bytes
    }
  end

  test "E1 sparse reads validate the range and ETag and match a local read", %{
    source: source,
    client: client,
    server: server,
    size: size
  } do
    # Confirm HTTP discovery works without HEAD support (405 on HEAD).
    RangeServer.fault(server, :no_head)
    local = Vortex.open!(@data)
    remote = Vortex.open!(source)
    assert Vortex.schema(remote) == Vortex.schema(local)

    {:ok, expected} = Vortex.take(local, [5, 6, 5])
    {:ok, actual} = Vortex.take(remote, [5, 6, 5])
    assert Array.to_rows!(actual) == Array.to_rows!(expected)
    assert {:ok, %{requests: requests, bytes_fetched: bytes}} = Storage.stats(client)
    assert requests >= 2
    assert bytes < size

    log = RangeServer.request_log(server)
    assert [%{method: :GET, headers: %{"range" => "bytes=-65535"}} | reads] = log
    assert Enum.all?(log, &(&1.method == :GET))
    assert Enum.all?(reads, &(&1.headers["if-match"] == ~s("fixture-v1")))
    refute inspect(remote) =~ "events.vortex"

    assert :ok = Storage.close(client)
    assert {:error, %Error{code: :closed}} = Vortex.open(source)
    assert {:ok, retained} = Vortex.take(remote, [5])
    assert Array.at!(retained, 0) == Array.at!(expected, 0)
  end

  test "custom headers reach the server and stay out of inspect", %{server: server} do
    token = "Bearer secret-token"

    {:ok, client} =
      Storage.new(
        endpoint: elem(server, 3),
        allow_http: true,
        headers: [{"Authorization", token}, {"x-tenant", "blue"}]
      )

    assert {:ok, _} = Vortex.open(Storage.object(client, "events.vortex"))
    log = RangeServer.request_log(server)
    assert log != []

    assert Enum.all?(
             log,
             &(&1.headers["authorization"] == token and &1.headers["x-tenant"] == "blue")
           )

    refute inspect(client) =~ "secret"

    for headers <- [
          [{"Range", "bytes=0-1"}],
          [{"if-match", "x"}],
          [{"host", "x"}],
          [{"bad name", "x"}],
          [{"x-a", "line\nbreak"}],
          [{"x-a", 1}],
          %{"x-a" => "b"}
        ] do
      assert_raise ArgumentError, fn ->
        Storage.new(endpoint: elem(server, 3), allow_http: true, headers: headers)
      end
    end

    assert_raise ArgumentError, ~r/only the :http backend/, fn ->
      Storage.new(endpoint: "https://s3.test", backend: :s3, headers: [{"x-a", "b"}])
    end
  end

  test "S3 credentials can be replaced while files stay open", %{server: server} do
    {:ok, client} =
      Storage.new(
        endpoint: elem(server, 3),
        allow_http: true,
        backend: :s3,
        bucket: "b",
        region: "us-east-1",
        credentials: {"FIRSTKEY", "secret"},
        cache_bytes: 0
      )

    {:ok, file} = Vortex.open(Storage.object(client, "events.vortex"))
    first = RangeServer.request_log(server)
    assert Enum.all?(first, &(&1.headers["authorization"] =~ "FIRSTKEY"))

    assert :ok = Storage.update_credentials(client, {"SECONDKEY", "secret", "session"})
    assert {:ok, _} = Vortex.read(file)
    later = Enum.drop(RangeServer.request_log(server), length(first))
    assert later != []
    assert Enum.all?(later, &(&1.headers["authorization"] =~ "SECONDKEY"))
    assert Enum.all?(later, &(&1.headers["x-amz-security-token"] == "session"))

    assert {:error, %Error{code: :permission_denied}} =
             Storage.update_credentials(client, {"", ""})

    {:ok, http} = Storage.new(endpoint: elem(server, 3), allow_http: true)

    assert {:error, %Error{code: :unsupported_operation}} =
             Storage.update_credentials(http, {"a", "b"})

    :ok = Storage.close(client)

    assert {:error, %Error{code: :closed}} = Storage.update_credentials(client, {"a", "b"})
  end

  test "E1 rejects a replaced object with the same length (both 412 and mismatched 206 ETag)" do
    schema = [{"id", :u64}]

    v1 =
      Array.from_columns!([{"id", Enum.to_list(0..65_535)}], schema: schema)
      |> Array.to_binary!(compression: :none, chunk_rows: 4096, chunk_bytes: 32_768)

    v2 =
      Array.from_columns!([{"id", Enum.to_list(100_000..165_535)}], schema: schema)
      |> Array.to_binary!(compression: :none, chunk_rows: 4096, chunk_bytes: 32_768)

    assert byte_size(v1) == byte_size(v2)
    assert v1 != v2

    server = RangeServer.start(v1)
    on_exit(fn -> RangeServer.stop(server) end)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 0)
    source = Storage.object(client, "same-len.vortex")

    file_412 = Vortex.open!(source)
    RangeServer.replace(server, ~s("fixture-v2"), v2, ignore_if_match: false)
    assert {:error, %Error{code: :source_changed}} = Vortex.take(file_412, [20_000])

    # Even if a server ignores If-Match and returns 206 with the new ETag and same size, reject it.
    RangeServer.replace(server, ~s("fixture-v1"), v1, ignore_if_match: false)
    file_206 = Vortex.open!(source)
    RangeServer.replace(server, ~s("fixture-v2"), v2, ignore_if_match: true)
    assert {:error, %Error{code: :source_changed}} = Vortex.take(file_206, [20_000])
  end

  test "E1 rejects full-object replies, malformed ranges, wrong lengths, 416, weak ETags, redirects and auth errors",
       %{
         source: source,
         client: client,
         server: server
       } do
    for fault <- [
          :ignore,
          :wrong_range,
          :malformed_range,
          :wrong_length,
          :range_not_satisfiable,
          :weak_etag,
          :redirect
        ] do
      RangeServer.clear_requests(server)
      RangeServer.fault(server, fault)
      assert {:error, %Error{code: :io}} = Vortex.open(source)
      # Non-transient protocol violations must not retry, apart from asking without a suffix.
      ranges = for request <- RangeServer.request_log(server), do: request.headers["range"]
      assert ranges == ["bytes=-65535", "bytes=0-0"]
    end

    for fault <- [:unauthorized, :forbidden] do
      RangeServer.clear_requests(server)
      RangeServer.fault(server, fault)
      assert {:error, %Error{code: :permission_denied}} = Vortex.open(source)
      assert length(RangeServer.request_log(server)) == 1
    end

    assert {:ok, _} = Storage.stats(client)
  end

  test "E1 retries dropped transfers, 503 transient errors and 429 rate limits with recorded delays",
       %{
         source: source,
         server: server
       } do
    local = Vortex.open!(@data)
    {:ok, expected} = Vortex.take(local, [25])
    file = Vortex.open!(source)

    # Mid-body disconnect: retries cleanly without stitching truncated prefix bytes.
    RangeServer.clear_requests(server)
    RangeServer.fault(server, :drop_once)
    assert {:ok, data} = Vortex.take(file, [25])
    assert Array.to_rows!(data) == Array.to_rows!(expected)

    drop_log = RangeServer.request_log(server)
    assert length(drop_log) >= 2
    assert Enum.all?(drop_log, &(&1.headers["if-match"] == ~s("fixture-v1")))

    # Two 503 transient errors and two 429 rate limits then success on a single-range read:
    # record actual ranges and backoff delays.
    single_bytes =
      Array.from_columns!([{"id", Enum.to_list(0..65_535)}], schema: [{"id", :u64}])
      |> Array.to_binary!(compression: :none, chunk_rows: 4096, chunk_bytes: 32_768)

    retry_server = RangeServer.start(single_bytes)
    on_exit(fn -> RangeServer.stop(retry_server) end)

    {:ok, retry_client} =
      Storage.new(endpoint: elem(retry_server, 3), allow_http: true, cache_bytes: 0)

    retry_file = Vortex.open!(Storage.object(retry_client, "retry.vortex"))

    for {fault, idx} <- [{:server_error, 10_000}, {:rate_limit, 25_000}] do
      RangeServer.clear_requests(retry_server)
      RangeServer.fault(retry_server, {:script, [fault, fault]})
      assert {:ok, actual} = Vortex.take(retry_file, [idx])
      assert Array.to_columns!(actual) == %{"id" => [idx]}

      log = RangeServer.request_log(retry_server)
      assert [a1, a2, a3] = log
      assert a1.headers["range"] == a2.headers["range"]
      assert a2.headers["range"] == a3.headers["range"]
      delay1 = a2.at_ms - a1.at_ms
      delay2 = a3.at_ms - a2.at_ms
      # Backoff formula is (25 << attempt) + jitter(0..30): >= 25ms then >= 50ms.
      assert delay1 >= 20 and delay1 < 500
      assert delay2 >= 45 and delay2 < 500
    end

    # Exhausting all 3 attempts returns :io after 3 tries.
    RangeServer.clear_requests(server)
    RangeServer.fault(server, :server_error)
    assert {:error, %Error{code: :io}} = Vortex.open(source)
    exhausted = RangeServer.request_log(server)
    assert length(exhausted) == 3
    [e1, e2, e3] = exhausted
    assert e2.at_ms - e1.at_ms >= 20
    assert e3.at_ms - e2.at_ms >= 45
  end

  describe "opening a remote file" do
    @tail "bytes=-65535"

    setup do
      numbers = Array.from_buffer!(:crypto.strong_rand_bytes(400_000), :i64)
      large = Array.to_binary!(Array.from_columns!(a: numbers), compression: :none)
      small = Array.to_binary!(Array.from_columns!(a: [1, nil, 3]), compression: :none)
      %{files: [large: large, small: small]}
    end

    defp serve(bytes, opts) do
      server = RangeServer.start(bytes)
      on_exit(fn -> RangeServer.stop(server) end)

      s3 = [backend: :s3, bucket: "b", region: "us-east-1", credentials: {"k", "secret"}]
      {backend, opts} = Keyword.pop(opts, :backend, :http)
      opts = if backend == :s3, do: s3 ++ opts, else: opts
      {:ok, client} = Storage.new([endpoint: elem(server, 3), allow_http: true] ++ opts)
      {server, client, Storage.object(client, "file.vortex")}
    end

    defp ranges(server) do
      log = for request <- RangeServer.request_log(server), do: request.headers["range"] || "head"
      RangeServer.clear_requests(server)
      log
    end

    test "takes one request, and none for the footer again", %{files: files} do
      for {size, bytes} <- files, backend <- [:http, :s3], cache <- [0, 1_000_000] do
        {server, client, source} = serve(bytes, backend: backend, cache_bytes: cache)
        expected = {:binary, bytes} |> Vortex.read!() |> Array.to_columns!()
        file = Vortex.open!(source)
        assert ranges(server) == [@tail]
        assert {:ok, %{requests: 1, bytes_fetched: fetched}} = Storage.stats(client)
        assert fetched == min(byte_size(bytes), 65_535)

        assert file |> Vortex.read!() |> Array.to_columns!() == expected
        read = ranges(server)
        # All of a small file is there already, if it may be kept.
        if size == :small and cache > 0, do: assert(read == []), else: assert(read != [])

        # What was cached is only checked against the object as it is now.
        again = Vortex.open!(source)
        first = if backend == :s3, do: "head", else: "bytes=0-0"
        assert ranges(server) == if(cache > 0, do: [first], else: [@tail])
        assert again |> Vortex.read!() |> Array.to_columns!() == expected
      end
    end

    test "falls back when a server has no suffix ranges, and remembers it", %{files: files} do
      faults = [
        :ignore,
        :range_not_satisfiable,
        :not_implemented,
        :no_content_range,
        :malformed_range,
        :wrong_range
      ]

      for {_, bytes} <- files, backend <- [:http, :s3], fault <- faults do
        {server, _client, source} = serve(bytes, backend: backend, cache_bytes: 0)
        RangeServer.fault(server, {:suffix, fault})
        expected = {:binary, bytes} |> Vortex.read!() |> Array.to_columns!()
        file = Vortex.open!(source)
        first = if backend == :s3, do: "head", else: "bytes=0-0"
        assert [@tail, ^first, "bytes=" <> _] = ranges(server), "#{backend} #{fault}"
        assert file |> Vortex.read!() |> Array.to_columns!() == expected

        ranges(server)
        Vortex.open!(source)
        assert [^first, "bytes=" <> _] = ranges(server), "#{backend} #{fault}"
      end
    end

    test "recovers from a server that is busy or drops the end", %{files: files} do
      for backend <- [:http, :s3], fault <- [:server_error, :rate_limit, :drop_once] do
        {server, _client, source} = serve(files[:large], backend: backend, cache_bytes: 0)
        fault = if fault == :drop_once, do: fault, else: {:script, [fault]}
        RangeServer.fault(server, fault)
        assert {:ok, _} = Vortex.open(source)
        assert hd(ranges(server)) == @tail

        # A passing failure says nothing about the ranges of the server.
        assert {:ok, _} = Vortex.open(source)
        assert ranges(server) == [@tail]
      end
    end

    test "sees a changed object, and its end belongs to the object it was read from", context do
      [large: v1, small: v2] = context.files

      for backend <- [:http, :s3] do
        {server, _client, source} = serve(v1, backend: backend, cache_bytes: 10_000_000)
        old = Vortex.open!(source)
        RangeServer.replace(server, ~s("fixture-v2"), v2)
        assert {:error, %Error{code: :source_changed}} = Vortex.read(old)
        assert source |> Vortex.read!() |> Array.to_columns!() == %{"a" => [1, nil, 3]}
      end
    end

    test "keeps its errors for missing, refused, empty and damaged objects", %{files: files} do
      for backend <- [:http, :s3] do
        {server, _client, source} = serve(files[:large], backend: backend)

        for {fault, code} <- [unauthorized: :permission_denied, forbidden: :permission_denied] do
          RangeServer.fault(server, fault)
          assert {:error, %Error{code: ^code}} = Vortex.open(source)
          assert ranges(server) == [@tail]
        end

        RangeServer.fault(server, nil)

        for bytes <- [binary_part(files[:large], 0, 100_000), "short"] do
          RangeServer.replace(server, ~s("cut"), bytes)
          assert {:error, %Error{code: code}} = Vortex.open(source)
          assert {:error, %Error{code: ^code}} = Vortex.open({:binary, bytes})
        end
      end
    end
  end

  test "E2 independent clients isolate caches", %{server: server} do
    endpoint = elem(server, 3)
    {:ok, first} = Storage.new(endpoint: endpoint, allow_http: true)
    {:ok, second} = Storage.new(endpoint: endpoint, allow_http: true)
    a = Vortex.open!(Storage.object(first, "events"))
    b = Vortex.open!(Storage.object(second, "events"))

    assert {:ok, _} = Vortex.take(a, [1])
    assert {:ok, _} = Vortex.take(a, [1])
    assert {:ok, %{cache_hits: first_hits}} = Storage.stats(first)
    assert first_hits > 0
    assert {:ok, _} = Vortex.take(b, [1])
    assert {:ok, %{cache_hits: second_hits}} = Storage.stats(second)
    assert second_hits < first_hits
  end

  test "E2 collapses duplicate in-flight reads and handles partial and full waiter cancellation" do
    schema = [{"id", :u64}]

    bytes =
      Array.from_columns!([{"id", Enum.to_list(0..65_535)}], schema: schema)
      |> Array.to_binary!(compression: :none, chunk_rows: 4096, chunk_bytes: 32_768)

    server = RangeServer.start(bytes)
    on_exit(fn -> RangeServer.stop(server) end)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 0)
    file = Vortex.open!(Storage.object(client, "coalesce.vortex"))

    # Case 1: Two waiters share one in-flight request; cancelling one leaves the other able to finish.
    RangeServer.clear_requests(server)
    RangeServer.fault(server, {:script, [{:barrier, self(), :partial}]})

    {waiter1, mon1} = spawn_monitor(fn -> Vortex.take(file, [20_000]) end)
    assert_receive {:partial, :arrived, handler, %{"range" => range}}, 2_000

    waiter2 = Task.async(fn -> Vortex.take(file, [20_000]) end)
    assert await_active_jobs(2)
    # Give waiter2's Tokio task a moment to attach to the shared flight.
    Process.sleep(25)
    assert length(RangeServer.request_log(server)) == 1

    Process.exit(waiter1, :kill)
    assert_receive {:DOWN, ^mon1, :process, ^waiter1, :killed}, 2_000

    send(handler, :release)
    assert {:ok, result} = Task.await(waiter2, 5_000)
    assert Array.to_columns!(result) == %{"id" => [20_000]}
    # Exactly one HTTP request served both waiters.
    assert [%{headers: %{"range" => ^range}}] = RangeServer.request_log(server)
    assert await_active_jobs(0)

    # Case 2: Cancelling the last waiter cancels the shared upstream HTTP request.
    RangeServer.clear_requests(server)
    RangeServer.fault(server, {:script, [{:barrier, self(), :last}]})

    {solo, mon_solo} = spawn_monitor(fn -> Vortex.take(file, [40_000]) end)
    assert_receive {:last, :arrived, _handler2, _headers}, 2_000

    Process.exit(solo, :kill)
    assert_receive {:DOWN, ^mon_solo, :process, ^solo, :killed}, 2_000
    assert_receive {:last, :client_closed}, 2_000
    assert await_active_jobs(0)
  end

  describe "a query that is cancelled while it reads a dictionary" do
    setup do
      hosts = for i <- 0..19_999, do: "host-#{rem(i * 7, 501)}"
      bytes = Array.to_binary!(Array.from_columns!([{"host", hosts}]))
      server = RangeServer.start(bytes)
      # Without a cache queries share nothing, and this one has no room for any data.
      {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 1)
      file = Vortex.open!(Storage.object(client, "hosts.vortex"))

      read = fn ->
        file |> Vortex.row_range(9_000, 3) |> Vortex.collect!() |> Array.to_columns!()
      end

      # Every request waits until the test lets it go.
      RangeServer.fault(server, {:barrier, self(), :held})
      {reader, monitor} = spawn_monitor(read)
      assert_receive {:held, :arrived, first, _}, 2_000
      handlers = [first | held(100)]
      Process.exit(reader, :kill)
      assert_receive {:DOWN, ^monitor, :process, ^reader, :killed}, 2_000
      assert await_active_jobs(0)

      expected = %{"host" => Enum.slice(hosts, 9_000, 3)}
      %{server: server, read: read, handlers: handlers, expected: expected}
    end

    test "leaves it to the next one", context do
      RangeServer.fault(context.server, nil)
      next = Task.async(context.read)
      Process.sleep(50)
      for handler <- context.handlers, do: send(handler, :release)
      assert Task.await(next) == context.expected

      # What was read stays, so only the codes are read again.
      RangeServer.clear_requests(context.server)
      assert context.read.() == context.expected
      assert length(RangeServer.request_log(context.server)) <= 1
    end

    test "does not leave its failure behind", context do
      RangeServer.fault(context.server, :server_error)
      for handler <- context.handlers, do: Process.exit(handler, :kill)
      Process.sleep(1_500)
      RangeServer.fault(context.server, nil)
      assert context.read.() == context.expected
    end
  end

  defp held(wait) do
    receive do
      {:held, :arrived, handler, _} -> [handler | held(wait)]
    after
      wait -> []
    end
  end

  test "a scan merges nearby segments, reads ahead and never reads a segment twice" do
    rows = 40_000
    names = for i <- 1..8, do: "c#{i}"

    table =
      Array.from_columns!(
        for {name, i} <- Enum.with_index(names) do
          {name, Enum.map(1..rows, &rem(&1 * (i + 7919), 65_521))}
        end
      )

    bytes = Array.to_binary!(table, compression: :none, chunk_rows: 1_000, chunk_bytes: 8_000)
    server = RangeServer.start(bytes)
    on_exit(fn -> RangeServer.stop(server) end)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 0)
    file = Vortex.open!(Storage.object(client, "merge.vortex"))
    expected = Array.to_columns!(table)

    plans = [
      collect: &(&1 |> Vortex.collect!() |> Array.to_columns!()),
      stream: fn plan ->
        plan
        |> Vortex.stream!()
        |> Enum.map(&Array.to_columns!/1)
        |> Enum.reduce(&Map.merge(&2, &1, fn _, left, right -> left ++ right end))
      end
    ]

    for {name, read} <- plans, columns <- [names, ["c3"]] do
      RangeServer.clear_requests(server)
      {:ok, before} = Storage.stats(client)
      assert read.(file |> Vortex.scan() |> Vortex.select(columns)) == Map.take(expected, columns)
      {:ok, stats} = Storage.stats(client)
      requests = length(RangeServer.request_log(server))
      fetched = stats.bytes_fetched - before.bytes_fetched

      # 40 chunks per column. Unmerged, one column takes 40 requests and all take 320. How
      # many reads meet depends on scheduling, so the bounds leave room.
      assert requests <= if(length(columns) == 1, do: 20, else: 80),
             "#{name} #{length(columns)} columns: #{requests} requests"

      assert fetched <= length(columns) * rows * 8 * 5 / 4 + 128 * 1024 * requests
      assert fetched <= byte_size(bytes) * 5 / 4
    end
  end

  test "E2 evicts cached ranges under pressure and skips caching entries larger than capacity" do
    schema = [{"id", :u64}]

    bytes =
      Array.from_columns!([{"id", Enum.to_list(0..65_535)}], schema: schema)
      |> Array.to_binary!(compression: :none, chunk_rows: 4096, chunk_bytes: 32_768)

    server = RangeServer.start(bytes)
    on_exit(fn -> RangeServer.stop(server) end)
    endpoint = elem(server, 3)

    # Small cache (~50 KiB): holds one ~33 KiB chunk range, evicts when another chunk is read.
    {:ok, tight} = Storage.new(endpoint: endpoint, allow_http: true, cache_bytes: 50_000)
    file = Vortex.open!(Storage.object(tight, "evict.vortex"))

    assert {:ok, r0} = Vortex.take(file, [10])
    assert Array.to_columns!(r0) == %{"id" => [10]}
    {:ok, %{requests: req_after_first, cache_hits: hits_before}} = Storage.stats(tight)

    assert {:ok, _} = Vortex.take(file, [10])
    {:ok, %{requests: req_after_hit, cache_hits: hits_after}} = Storage.stats(tight)
    assert req_after_hit == req_after_first
    assert hits_after > hits_before

    # Fetch distinct chunks across the file to exceed 50_000 bytes and evict chunk 0.
    for row <- [10_000, 20_000, 30_000, 40_000] do
      assert {:ok, res} = Vortex.take(file, [row])
      assert Array.to_columns!(res) == %{"id" => [row]}
    end

    {:ok, %{requests: req_before_refetch}} = Storage.stats(tight)
    assert {:ok, r0_again} = Vortex.take(file, [10])
    assert Array.to_columns!(r0_again) == %{"id" => [10]}
    {:ok, %{requests: req_after_refetch}} = Storage.stats(tight)
    assert req_after_refetch > req_before_refetch

    # Entry larger than cache_bytes (1 KiB): succeeds without crashing and is never cached.
    {:ok, tiny} = Storage.new(endpoint: endpoint, allow_http: true, cache_bytes: 1_024)
    tiny_file = Vortex.open!(Storage.object(tiny, "evict.vortex"))
    assert {:ok, _} = Vortex.take(tiny_file, [10])
    {:ok, %{requests: tiny_req1}} = Storage.stats(tiny)
    assert {:ok, again} = Vortex.take(tiny_file, [10])
    assert Array.to_columns!(again) == %{"id" => [10]}
    {:ok, %{requests: tiny_req2}} = Storage.stats(tiny)
    assert tiny_req2 > tiny_req1
  end

  test "E2 concurrent sparse reads match local source and record actual ranges", %{
    server: server,
    size: size
  } do
    local = Vortex.open!(@data)
    {:ok, client} = Storage.new(endpoint: elem(server, 3), allow_http: true, cache_bytes: 262_144)
    remote = Vortex.open!(Storage.object(client, "events.vortex"))

    index_sets = [
      [0, 5, 10],
      [5, 6, 5],
      [100, 200, 100],
      [2050, 2051],
      [5, 2050, 0],
      [4100, 4101, 4100],
      [10, 4100],
      [25, 26, 27]
    ]

    results =
      index_sets
      |> Enum.map(fn indices ->
        Task.async(fn ->
          {:ok, exp} = Vortex.take(local, indices)
          {:ok, act} = Vortex.take(remote, indices)
          {indices, Array.to_rows!(exp), Array.to_rows!(act)}
        end)
      end)
      |> Task.await_many(10_000)

    for {_indices, expected, actual} <- results do
      assert actual == expected
    end

    ranges =
      server
      |> RangeServer.request_log()
      |> Enum.map(& &1.headers["range"])
      |> Enum.uniq()

    assert length(ranges) >= 2
    assert {:ok, %{bytes_fetched: fetched}} = Storage.stats(client)
    assert fetched > 0 and fetched < size
  end

  test "J3 orphan staging cleanup removes only unowned .vortex-stage-* entries" do
    dir =
      Path.join(
        System.tmp_dir!(),
        "vortex-stage-clean-#{Base.encode16(:crypto.strong_rand_bytes(6))}"
      )

    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    unrelated_file = Path.join(dir, "keep-me.txt")
    unrelated_dir = Path.join(dir, "keep-dir")
    orphan_dir = Path.join(dir, ".vortex-stage-orphan1")
    orphan_file = Path.join(dir, ".vortex-stage-orphan2")

    File.write!(unrelated_file, "important")
    File.mkdir_p!(unrelated_dir)
    File.write!(Path.join(unrelated_dir, "nested.txt"), "nested")
    File.mkdir_p!(orphan_dir)
    File.write!(Path.join(orphan_dir, "object.vortex"), :binary.copy(<<1>>, 4096))
    File.write!(orphan_file, :binary.copy(<<2>>, 1024))

    assert {:ok, %{removed: 2, bytes_reclaimed: 5120}} = Storage.cleanup_staging(dir)
    assert File.exists?(unrelated_file)
    assert File.exists?(Path.join(unrelated_dir, "nested.txt"))
    refute File.exists?(orphan_dir)
    refute File.exists?(orphan_file)

    assert {:ok, %{removed: 0, bytes_reclaimed: 0}} = Storage.cleanup_staging(dir)
    assert {:error, %Error{code: :not_found}} = Storage.cleanup_staging(Path.join(dir, "missing"))
  end

  defp await_active_jobs(expected), do: await_active_jobs(expected, 200)
  defp await_active_jobs(_expected, 0), do: false

  defp await_active_jobs(expected, remaining) do
    case Vortex.Native.active_jobs() do
      {:ok, ^expected} ->
        true

      _ ->
        Process.sleep(10)
        await_active_jobs(expected, remaining - 1)
    end
  end
end
