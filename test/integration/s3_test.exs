defmodule Vortex.S3Test do
  use ExUnit.Case, async: false

  require Vortex
  alias Vortex.{Array, Error, Storage}
  alias Vortex.Test.Provider

  @tag :s3
  @tag :tmp_dir
  test "O E7 local, HTTP and Moto routes agree on the ordered digest", %{tmp_dir: dir} do
    client = fresh_client()
    result = Provider.e7(client, "e7/events.vortex", dir, :moto)
    assert result.count == 10_001
    assert {:ok, %{requests: requests, bytes_fetched: bytes}} = Storage.stats(client)
    assert requests > 1
    assert bytes > 0

    File.write!(
      Provider.signal("e7.json"),
      Jason.encode!(Map.merge(result, %{requests: requests, bytes_fetched: bytes}))
    )
  end

  @tag :s3
  test "O concurrent create-only single PUTs publish exactly one complete value" do
    client = fresh_client()
    key = "test/single-put-race.vortex"

    results =
      for value <- [10, 20] do
        Task.async(fn ->
          {value, Storage.write(client, key, Array.from_list!([value], dtype: :i64))}
        end)
      end
      |> Task.await_many(10_000)

    assert [{winner, {:ok, %{write_id: receipt}}}] =
             Enum.filter(results, &match?({_, {:ok, _}}, &1))

    assert [{_, {:error, %Error{code: :already_exists}}}] =
             Enum.filter(results, &match?({_, {:error, _}}, &1))

    assert {:ok, {:committed, _}} = Storage.reconcile(client, key, receipt)
    assert [^winner] = client |> Storage.object(key) |> Vortex.read!() |> Array.to_list!()
  end

  @tag :s3
  test "O cancelling a parked Moto range read releases its job" do
    client = fresh_client()
    key = "test/cancel-read.vortex"
    array = Array.from_columns!([{"id", Enum.to_list(0..65_535)}], schema: [{"id", :u64}])

    assert {:ok, _} =
             Storage.write(client, key, array,
               compression: :none,
               chunk_rows: 2048,
               chunk_bytes: 16_384
             )

    Vortex.with_file!(Storage.object(client, key), fn file ->
      File.touch!(Provider.signal("cancel-read.armed"))
      {owner, monitor} = spawn_monitor(fn -> Vortex.take(file, [42_000]) end)
      assert Provider.await_signal("cancel-read.reached")
      Process.exit(owner, :kill)
      assert_receive {:DOWN, ^monitor, :process, ^owner, :killed}, 5_000
      assert Provider.await(fn -> Vortex.Native.active_jobs() == {:ok, 0} end)
    end)
  end

  @tag :s3
  test "E3 conditional object publication and authenticated range reads through an emulator" do
    endpoint = System.fetch_env!("VORTEX_S3_ENDPOINT")
    bucket = System.fetch_env!("VORTEX_S3_BUCKET")

    {:ok, client} =
      Storage.new(
        backend: :s3,
        endpoint: endpoint,
        bucket: bucket,
        region: "us-east-1",
        credentials: {"test", "test"},
        allow_http: true
      )

    array =
      Array.from_columns!([{"id", [1, 2, 3]}, {"value", ["a", "b", "c"]}],
        schema: [{"id", :u64}, {"value", :utf8}]
      )

    source = Storage.object(client, "test/events.vortex")
    assert :ok = Vortex.write(source, array)
    assert {:error, %Error{code: :already_exists}} = Vortex.write(source, array)
    file = Vortex.open!(source)
    assert Vortex.row_count(file) == 3
    assert {:ok, taken} = Vortex.take(file, [2, 0, 2])
    assert Array.to_columns!(taken) == %{"id" => [3, 1, 3], "value" => ["c", "a", "c"]}
    assert :ok = Vortex.close(file)
    assert :ok = Storage.close(client)
  end

  @tag :s3
  test "H2 remote writes apply the same edition and compression settings" do
    {:ok, client} =
      Storage.new(
        backend: :s3,
        endpoint: System.fetch_env!("VORTEX_S3_ENDPOINT"),
        bucket: System.fetch_env!("VORTEX_S3_BUCKET"),
        region: "us-east-1",
        credentials: {"test", "test"},
        allow_http: true
      )

    ids = Enum.to_list(0..4_999)
    texts = Enum.map(ids, &"value-#{rem(&1, 9)}-#{String.duplicate("y", 64)}")

    array =
      Array.from_columns!([{"id", ids}, {"text", texts}], schema: [{"id", :u64}, {"text", :utf8}])

    run = System.unique_integer([:positive])

    sizes =
      for compression <- [:none, :compact], into: %{} do
        key = "policy/#{run}-#{compression}.vortex"

        assert {:ok, %{bytes: put_bytes}} =
                 Storage.write(client, key, array,
                   edition: "core2025.10.0",
                   compression: compression
                 )

        assert {:ok, %{bytes: stream_bytes}} =
                 Storage.write_stream(client, key <> ".stream", [array], compression: compression)

        for object <- [key, key <> ".stream"] do
          read = Vortex.read!(Storage.object(client, object))
          assert Array.to_columns!(read) == %{"id" => ids, "text" => texts}
        end

        {compression, {put_bytes, stream_bytes}}
      end

    assert elem(sizes.none, 0) > elem(sizes.compact, 0)
    assert elem(sizes.none, 1) > elem(sizes.compact, 1)

    assert {:error, %Error{code: :unsupported_operation}} =
             Storage.write(client, "policy/#{run}-bad.vortex", array, compression: :lz4)

    assert :ok = Storage.close(client)
  end

  @tag :s3
  test "J1 S3 same-length replacement, credential isolation, concurrent sparse reads and expired credentials" do
    endpoint = System.fetch_env!("VORTEX_S3_ENDPOINT")
    bucket = System.fetch_env!("VORTEX_S3_BUCKET")
    run = System.unique_integer([:positive])

    base = [
      backend: :s3,
      endpoint: endpoint,
      bucket: bucket,
      region: "us-east-1",
      allow_http: true
    ]

    {:ok, client_a} = Storage.new(base ++ [credentials: {"cred-a", "secret-a"}])
    {:ok, client_b} = Storage.new(base ++ [credentials: {"cred-b", "secret-b"}])

    {:ok, expired} =
      Storage.new(base ++ [credentials: {"expired", "expired-secret", "expired-token"}])

    on_exit(fn ->
      Storage.close(client_a)
      Storage.close(client_b)
      Storage.close(expired)
    end)

    schema = [{"id", :u64}]
    arr1 = Array.from_columns!([{"id", Enum.to_list(0..65_535)}], schema: schema)
    arr2 = Array.from_columns!([{"id", Enum.to_list(100_000..165_535)}], schema: schema)
    key = "j1/#{run}-same-len.vortex"

    assert {:ok, %{bytes: bytes1}} =
             Storage.write(client_a, key, arr1,
               compression: :none,
               chunk_rows: 4096,
               chunk_bytes: 32_768
             )

    # Credential-scope isolation: client_a populates its cache, client_b must not reuse it.
    file_a = Vortex.open!(Storage.object(client_a, key))
    file_b = Vortex.open!(Storage.object(client_b, key))

    assert {:ok, _} = Vortex.take(file_a, [10])
    assert {:ok, _} = Vortex.take(file_a, [10])
    assert {:ok, %{cache_hits: hits_a}} = Storage.stats(client_a)
    assert hits_a > 0

    assert {:ok, %{cache_hits: 0}} = Storage.stats(client_b)
    assert {:ok, taken_b} = Vortex.take(file_b, [10])
    assert Array.to_columns!(taken_b) == %{"id" => [10]}
    assert {:ok, %{cache_hits: hits_b}} = Storage.stats(client_b)
    assert hits_b < hits_a

    # Concurrent sparse reads through S3.
    sparse =
      [[0, 5], [10_000, 10_001], [20_000, 5, 20_000], [50_000, 0]]
      |> Enum.map(fn indices ->
        Task.async(fn ->
          {:ok, arr} = Vortex.take(file_b, indices)
          {indices, Array.to_columns!(arr)}
        end)
      end)
      |> Task.await_many(10_000)

    for {indices, cols} <- sparse do
      assert cols == %{"id" => indices}
    end

    # Same-length replacement: overwrite with different values of exact same byte size.
    assert {:ok, %{bytes: ^bytes1}} =
             Storage.write(client_a, key, arr2,
               overwrite: true,
               compression: :none,
               chunk_rows: 4096,
               chunk_bytes: 32_768
             )

    assert {:error, %Error{code: :source_changed}} = Vortex.take(file_a, [30_000])

    # Expired provider credentials fail fast with :permission_denied (single attempt, no retry).
    assert {:error, %Error{code: :permission_denied}} =
             Vortex.open(Storage.object(expired, key))

    assert {:ok, %{requests: 1}} = Storage.stats(expired)

    assert {:error, %Error{code: :permission_denied}} =
             Storage.write(expired, "j1/#{run}-expired.vortex", arr1)

    assert {:error, %Error{code: :permission_denied}} =
             Storage.write(expired, "j1/#{run}-expired-mp.vortex", arr1, multipart_threshold: 0)

    # Mid-scan credential expiration (400 ExpiredToken on GET range) fails fast with :permission_denied.
    mid_key = "j1/#{run}/mid-expire.vortex"
    assert {:ok, _} = Storage.write(client_a, mid_key, arr1, compression: :none, chunk_rows: 4096)
    {:ok, mid_client} = Storage.new(base ++ [credentials: {"cred-a", "secret-a"}, cache_bytes: 0])
    on_exit(fn -> Storage.close(mid_client) end)

    assert {:error, %Error{code: :permission_denied}} =
             Vortex.open(Storage.object(mid_client, mid_key))

    assert {:ok, %{requests: 2}} = Storage.stats(mid_client)

    assert :ok = Vortex.close(file_a)
    assert :ok = Vortex.close(file_b)
  end

  @tag :s3
  test "a dataset lists, prunes and reads the partitions that a write created" do
    client = fresh_client()
    base = Storage.object(client, "partitioned/events")

    rows =
      for id <- 1..100,
          do: %{id: id, day: Date.add(~D[2026-12-01], rem(id, 4)), kind: "k #{rem(id, 2)}"}

    assert :ok = Vortex.write(base, rows, partition_by: [:day, :kind])

    assert {:error, %Error{code: :already_exists}} =
             Vortex.write(base, rows, partition_by: [:day, :kind])

    {:ok, _} = Storage.write(client, "partitioned/events-other.vortex", Array.from_list!([1]))

    listed = Storage.list!(client, "partitioned/events/")
    assert Enum.map(listed, & &1.key) == Enum.sort(Enum.map(listed, & &1.key))
    assert length(listed) == 4 and Enum.all?(listed, &(&1.bytes > 0))
    assert length(Storage.list!(client, "partitioned/ev")) == 5
    assert Storage.list!(client, "partitioned/none") == []

    assert {:error, %Error{code: :resource_limit}} =
             Storage.list(client, "partitioned/", max_objects: 4)

    elsewhere =
      Storage.new!(
        backend: :s3,
        endpoint: System.fetch_env!("VORTEX_S3_ENDPOINT"),
        bucket: "vortex-no-such-bucket",
        region: "us-east-1",
        allow_http: true,
        credentials: {"test", "test"}
      )

    for result <- [
          Storage.list(elsewhere, ""),
          Vortex.Dataset.open(Storage.object(elsewhere, "events/")),
          Storage.write(elsewhere, "a.vortex", Array.from_list!([1])),
          Storage.write(elsewhere, "a.vortex", Array.from_list!([1]), multipart_threshold: 0)
        ] do
      assert {:error, %Error{code: :not_found} = error} = result
      assert error.message =~ "the bucket does not exist"
    end

    dataset = Vortex.Dataset.open!(Storage.object(client, "partitioned/events/"))
    assert Vortex.columns(dataset) == ["id", "day", "kind"]
    ids = &(&1 |> Vortex.collect!() |> Array.to_columns!() |> Map.fetch!("id") |> Enum.sort())
    assert ids.(Vortex.scan(dataset)) == Enum.to_list(1..100)

    {:ok, %{requests: before}} = Storage.stats(client)
    day = Vortex.filter(dataset, Vortex.expr(day == ~D[2026-12-02]))
    assert ids.(day) == Enum.filter(1..100, &(rem(&1, 4) == 1))
    {:ok, %{requests: one_file}} = Storage.stats(client)
    ids.(Vortex.scan(dataset))
    {:ok, %{requests: all_files}} = Storage.stats(client)
    assert all_files - one_file == 4 * (one_file - before)
  end

  @tag :s3
  test "keys are stored, listed and opened exactly as given" do
    client = fresh_client()
    folder = "exact/50%/"
    names = ["100%.vortex", "100%25.vortex", "a%3Ab.vortex", "x~y#z?[1]{2}|^`\"<*>\\.vortex"]
    parts = [multipart_threshold: 0]

    for {name, id} <- Enum.with_index(names), {prefix, opts} <- [{"p-", parts}, {"", []}] do
      key = folder <> prefix <> name
      array = Array.from_list!([id])
      assert {:ok, %{write_id: receipt}} = Storage.write(client, key, array, opts)
      assert {:ok, {:committed, _}} = Storage.reconcile(client, key, receipt)
      assert [%{key: ^key}] = Storage.list!(client, key)
      assert client |> Storage.object(key) |> Vortex.read!() |> Array.to_list!() == [id]
    end

    expected = for name <- names, prefix <- ["", "p-"], do: folder <> prefix <> name
    assert Enum.map(Storage.list!(client, folder), & &1.key) == Enum.sort(expected)

    values = ["a:b", "50%", "x/y", "é~", "plain"]
    base = Storage.object(client, "exact/dataset")
    assert :ok = Vortex.write(base, [id: Enum.to_list(1..5), k: values], partition_by: :k)
    dataset = Vortex.Dataset.open!(Storage.object(client, "exact/dataset/"))
    read = dataset |> Vortex.scan() |> Vortex.collect!() |> Array.to_columns!()
    assert Map.new(Enum.zip(read["k"], read["id"])) == Map.new(Enum.zip(values, 1..5))
  end

  defp fresh_client do
    {:ok, client} =
      Storage.new(
        backend: :s3,
        endpoint: System.fetch_env!("VORTEX_S3_ENDPOINT"),
        bucket: System.fetch_env!("VORTEX_S3_BUCKET"),
        region: "us-east-1",
        credentials: {"test", "test"},
        cache_bytes: 0,
        allow_http: true
      )

    on_exit(fn -> Storage.close(client) end)
    client
  end
end
