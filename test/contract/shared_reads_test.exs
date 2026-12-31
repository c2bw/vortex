Code.require_file("../support/s3_server.exs", __DIR__)

defmodule Vortex.SharedReadsTest do
  # The queries on one open file share the readers of its dictionaries and zone maps.
  # Not async, as some tests look at what all files of the VM hold.
  use ExUnit.Case, async: false

  import Vortex.Expr
  alias Vortex.{Array, Cursor, Error, Runtime, Scan, Storage}
  alias Vortex.Test.{RangeServer, S3Server}

  @rows 60_000

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    hosts = for i <- 0..(@rows - 1), do: if(rem(i, 97) != 0, do: "host-#{rem(i * 7, 501)}")
    table = Array.from_columns!([{"id", Enum.to_list(0..(@rows - 1))}, {"host", hosts}])
    path = Path.join(dir, "hosts.vortex")
    :ok = Vortex.write(path, table)
    %{path: path, hosts: List.to_tuple(hosts)}
  end

  defp open(:path, path), do: Vortex.open!(path)
  defp open(:binary, path), do: Vortex.open!({:binary, File.read!(path)})

  for kind <- [:path, :binary] do
    test "many queries on one #{kind}, more than its readers last for", context do
      %{path: path, hosts: hosts} = context
      file = open(unquote(kind), path)
      # A reader that starts before and ends after they were replaced.
      {:ok, cursor} = Vortex.Scan.cursor(Vortex.scan(file), batch_size: 1_000)
      assert {:ok, first} = Vortex.Cursor.next(cursor)

      1..600
      |> Task.async_stream(
        fn n ->
          at = rem(n * 7_919, @rows)
          name = "host-#{rem(n, 501)}"
          one = file |> Vortex.select(["host"]) |> Vortex.row_range(at, 1) |> Vortex.collect!()
          assert Array.to_columns!(one) == %{"host" => [elem(hosts, at)]}

          range = at..min(at + 999, @rows - 1)

          assert file
                 |> Vortex.filter(eq(col("host"), lit(name, :utf8)))
                 |> Vortex.row_range(at, 1_000)
                 |> Vortex.count!() == Enum.count(range, &(elem(hosts, &1) == name))
        end,
        max_concurrency: 8,
        timeout: 60_000
      )
      |> Stream.run()

      rest = Stream.repeatedly(fn -> Vortex.Cursor.next(cursor) end)
      rest = for {:ok, batch} <- Enum.take_while(rest, &(&1 != :eof)), do: batch
      assert Enum.flat_map([first | rest], &Array.to_columns!(&1)["host"]) == Tuple.to_list(hosts)

      :ok = Vortex.close(file)
      assert {:error, %Error{code: :closed}} = Vortex.count(Vortex.filter(file, gt(col("id"), 1)))
    end
  end

  describe "a read that fails" do
    @wide 40_000
    @columns 12

    setup %{tmp_dir: dir} do
      bytes =
        Array.to_binary!(
          Array.from_columns!(
            for c <- 1..@columns do
              {"h#{c}", for(i <- 0..(@wide - 1), do: "c#{c}-host-#{rem(i * 7, 2501)}")}
            end
          ),
          chunk_rows: 10_000
        )

      %{bytes: bytes, path: Path.join(dir, "wide.vortex")}
    end

    defp wide_row(at) do
      Map.new(1..@columns, &{"h#{&1}", ["c#{&1}-host-#{rem(at * 7, 2501)}"]})
    end

    defp row(file, at, opts \\ []) do
      with {:ok, data} <- file |> Vortex.row_range(at, 1) |> Vortex.collect(opts),
           do: Array.to_columns!(data)
    end

    # The file has only its first bytes while `fun` runs, and is the same again afterwards.
    defp damaged(path, bytes, fun) do
      {:ok, device} = :file.open(path, [:read, :write, :raw, :binary])
      {:ok, _} = :file.position(device, 100)
      :ok = :file.truncate(device)
      result = fun.()
      :ok = :file.pwrite(device, 0, bytes)
      :ok = :file.close(device)
      result
    end

    test "of a local file fails no later query", %{bytes: bytes, path: path} do
      File.write!(path, bytes)
      file = Vortex.open!(path)

      for at <- [5, 15_000, 25_000, 35_000] do
        assert {:error, %Error{}} = damaged(path, bytes, fn -> row(file, at) end)
        for _ <- 1..@columns, do: assert(row(file, at) == wide_row(at))
      end
    end

    test "of a local file fails no query that began before it", %{bytes: bytes, path: path} do
      File.write!(path, bytes)
      file = Vortex.open!(path)

      for filter <- [nil, gt(col("h1"), "")] do
        plan = if filter, do: Vortex.filter(file, filter), else: Vortex.scan(file)
        {:ok, cursor} = Scan.cursor(plan, batch_size: 1_000)
        {:ok, first} = Cursor.next(cursor)

        damaged(path, bytes, fn ->
          for at <- [15_000, 25_000, 35_000], do: assert({:error, _} = row(file, at))
        end)

        rest = Stream.repeatedly(fn -> Cursor.next(cursor) end) |> Enum.take_while(&(&1 != :eof))
        rows = for {:ok, batch} <- [{:ok, first} | rest], do: Array.length(batch)
        assert {length(rows), Enum.sum(rows)} == {length(rest) + 1, @wide}
      end
    end

    # An open cursor holds the readers that it began with, and with them the reads that failed.
    for source <- [:local, :remote] do
      test "of a #{source} file fails no later query while a cursor is open", %{path: path} do
        # Larger than what is read to open it.
        blocks = 16
        value = &"c#{&1}-host-#{div(&2, 50_000)}-#{rem(&2 * 7, 301)}"

        batches =
          Stream.map(0..(blocks - 1), fn block ->
            rows = (block * 50_000)..(block * 50_000 + 49_999)
            Array.from_columns!(for c <- 1..8, do: {"h#{c}", Enum.map(rows, &value.(c, &1))})
          end)

        {:ok, _} =
          Vortex.Writer.write_stream(path, batches, durability: :none, chunk_rows: 50_000)

        bytes = File.read!(path)

        {file, failing} =
          case unquote(source) do
            :local ->
              {Vortex.open!(path), &damaged(path, bytes, &1)}

            :remote ->
              server = RangeServer.start(bytes)
              opts = [endpoint: elem(server, 3), allow_http: true, cache_bytes: 1]

              {Vortex.open!(Storage.object(Storage.new!(opts), "wide.vortex")),
               fn fun ->
                 RangeServer.fault(server, :server_error)
                 result = fun.()
                 RangeServer.fault(server, nil)
                 result
               end}
          end

        {:ok, cursor} = Scan.cursor(Vortex.select(file, ["h1"]), batch_size: 100)
        {:ok, _} = Cursor.next(cursor)

        for at <- [620_000, 780_000] do
          assert {:error, %Error{}} = failing.(fn -> row(file, at) end)
          expected = Map.new(1..8, &{"h#{&1}", [value.(&1, at)]})
          for _ <- 1..5, do: assert(row(file, at) == expected)
          assert Array.to_columns!(Vortex.take!(file, [at])) == expected
        end

        assert {:ok, _} = Cursor.next(cursor)
        :ok = Cursor.close(cursor)
      end
    end

    for {name, timeout} <- [error: nil, timeout: 30] do
      test "of a remote file fails no later query, after #{name}", %{bytes: bytes} do
        server = RangeServer.start(bytes)
        # Queries share readers only with a cache, and this one has no room for any data.
        opts = [endpoint: elem(server, 3), allow_http: true, cache_bytes: 1]
        file = Vortex.open!(Storage.object(Storage.new!(opts), "wide.vortex"))
        opts = if unquote(timeout), do: [timeout: unquote(timeout)], else: []

        for at <- [5, 15_000, 25_000, 35_000] do
          RangeServer.fault(server, :server_error)
          assert {:error, %Error{}} = row(file, at, opts)
          # What a cancelled query has started fails later.
          if unquote(timeout), do: Process.sleep(250)
          RangeServer.fault(server, nil)
          for _ <- 1..@columns, do: assert(row(file, at) == wide_row(at))
        end
      end
    end

    test "of a cancelled query fails no other that waits for the same", %{bytes: bytes} do
      server = RangeServer.start(bytes)
      opts = [endpoint: elem(server, 3), allow_http: true, cache_bytes: 1]
      file = Vortex.open!(Storage.object(Storage.new!(opts), "wide.vortex"))
      column = Vortex.select(file, ["h1"])
      expected = Map.take(wide_row(5), ["h1"])

      for query <- [
            fn -> row(column, 5) end,
            fn -> column |> Vortex.row_range(5, 1) |> Vortex.stream!() |> first_row() end,
            fn ->
              column |> Vortex.filter(gt(col("h1"), "")) |> Vortex.stream!() |> first_row(5)
            end,
            fn ->
              Vortex.count!(Vortex.filter(file, eq(col("h1"), "c1-host-35")))
              |> then(&(&1 > 0 && expected))
            end
          ] do
        RangeServer.fault(server, {:barrier, self(), :held})
        {:error, %Error{code: :timeout}} = row(column, 5, timeout: 200)
        waiting = Task.async(query)
        handlers = held(200)
        # Each request is tried two more times, and then the server is well again.
        errors = List.duplicate(:server_error, 2 * length(handlers))
        RangeServer.fault(server, {:script, errors})
        for handler <- handlers, do: Process.exit(handler, :kill)
        assert Task.await(waiting) == expected
        RangeServer.fault(server, nil)
        # Later queries read with others again.
        assert row(column, 5) == expected
      end
    end

    defp first_row(stream, at \\ 0) do
      stream |> Enum.at(0) |> Array.slice!(at, 1) |> Array.to_columns!()
    end

    defp held(wait) do
      receive do
        {:held, :arrived, handler, _} -> [handler | held(wait)]
      after
        wait -> []
      end
    end
  end

  describe "an object that changes" do
    # No row passes the filter, and the statistics of the blocks tell, which readers keep.
    defp gap(version) do
      rows = 0..199_999

      Array.to_binary!(
        Array.from_columns!([
          {"id", Enum.to_list(rows)},
          {"gap", for(i <- rows, do: div(i, 20_000) * 1_000 + rem(i, 10))},
          {"v", for(i <- rows, do: version * 1_000_000 + rem(i * 7919, 1_000))}
        ]),
        chunk_rows: 20_000
      )
    end

    defp gap_queries do
      plan = &Vortex.filter(&1, eq(col("gap"), 3_500))

      [
        count: &Vortex.count(plan.(&1)),
        collect: &Vortex.collect(plan.(&1)),
        limit: &(&1 |> plan.() |> Vortex.limit(5) |> Vortex.collect()),
        sum: &Vortex.sum(plan.(&1), :id),
        stream: fn file ->
          try do
            {:ok, file |> plan.() |> Vortex.stream!() |> Enum.count()}
          rescue
            error in Error -> {:error, error}
          end
        end
      ]
    end

    test "is noticed by every query without a cache" do
      [old, new] = [gap(1), gap(2)]

      for {name, query} <- gap_queries() do
        server = RangeServer.start(old)
        opts = [endpoint: elem(server, 3), allow_http: true, cache_bytes: 0]
        file = Vortex.open!(Storage.object(Storage.new!(opts), "gap.vortex"))
        for _ <- 1..2, do: assert({:ok, _} = query.(file))
        RangeServer.replace(server, ~s("fixture-v2"), new)
        assert {^name, {:error, %Error{code: :source_changed}}} = {name, query.(file)}
      end
    end

    test "through the same client is noticed by every query" do
      old = gap(1)
      server = S3Server.start()
      key = "gap.vortex"

      # The cache keeps the ranges of an object that is overwritten, so there it has no room.
      for {change, cache} <- [delete: 8 * 1024 * 1024, write: 1, write_stream: 1],
          {name, query} <- gap_queries() do
        S3Server.put(server, key, old)
        client = S3Server.client(server, cache_bytes: cache)
        object = Storage.object(client, key)
        file = Vortex.open!(object)
        for _ <- 1..2, do: assert({:ok, _} = query.(file))
        new = Array.from_columns!([{"id", [1]}])

        case change do
          :delete -> :ok = Storage.delete(client, key)
          :write -> {:ok, _} = Storage.write(client, key, new, overwrite: true)
          :write_stream -> {:ok, _} = Vortex.Writer.write_stream(object, [new], overwrite: true)
        end

        assert {^change, ^name, {:error, %Error{code: :source_changed}}} =
                 {change, name, query.(file)}
      end
    end
  end

  describe "what readers hold" do
    @limit 64 * 1024 * 1024

    # Blocks with a large dictionary each.
    defp texts(path, blocks) do
      batches =
        Stream.map(1..blocks, fn block ->
          texts =
            for i <- 1..20_000, do: Base.encode16(:crypto.hash(:sha256, <<block::32, i::32>>))

          Array.from_columns!([{"t", texts ++ Enum.shuffle(texts) ++ Enum.shuffle(texts)}])
        end)

      {:ok, _} = Vortex.Writer.write_stream(path, batches, durability: :none)
      :ok
    end

    defp held_bytes, do: Runtime.stats().reader_bytes

    test "has a bound for all open files", %{tmp_dir: dir} do
      path = Path.join(dir, "texts.vortex")
      texts(path, 3)
      files = for _ <- 1..60, do: Vortex.open!(path)
      before = held_bytes()

      seen =
        for file <- files do
          for at <- [0, 60_000, 120_000] do
            assert file |> Vortex.row_range(at, 1) |> Vortex.collect!() |> Array.length() == 1
          end

          held_bytes()
        end

      assert hd(seen) > before
      assert Enum.max(seen) > div(@limit, 2)
      assert Enum.max(seen) <= @limit

      # Many at once go over it for a moment at most.
      files
      |> Task.async_stream(&Vortex.count!(Vortex.filter(&1, eq(col("t"), "x"))), timeout: 60_000)
      |> Stream.run()

      assert held_bytes() <= @limit
      for file <- files, do: :ok = Vortex.close(file)
      assert held_bytes() <= before
    end

    test "has a bound for one file, however much is read of it", %{tmp_dir: dir} do
      path = Path.join(dir, "texts.vortex")
      texts(path, 20)
      before = held_bytes()
      file = Vortex.open!(path)
      # Opening it counts for nothing.
      assert held_bytes() == before

      seen = for _ <- Vortex.stream!(file), do: held_bytes()
      assert Enum.max(seen) > before
      assert Enum.max(seen) - before <= 16 * 1024 * 1024
      :ok = Vortex.close(file)
    end
  end
end
