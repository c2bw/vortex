# The Elixir half of scripts/s3_live.py, which sets the environment and removes the files.

defmodule VortexS3Live do
  require Vortex
  alias Vortex.{Array, Dataset, Error, Session, Storage}

  @rows 4_000_000
  # Uploads any file in parts. By default only those over 64 MiB are.
  @parts [multipart_threshold: 0, part_size: 5 * 1024 * 1024, timeout: 120_000]

  def run do
    prefix = env("PREFIX")
    client = client()

    table = Array.from_columns!(id: Enum.to_list(1..@rows), v: Enum.map(1..@rows, &value/1))

    context = %{client: client, prefix: prefix, table: table, total: total(table)}

    results =
      for {name, check} <- checks() do
        {time, result} = :timer.tc(fn -> attempt(check, context) end)
        {status, note} = result
        IO.puts("#{status} #{name} (#{div(time, 1000)} ms) #{note}")
        File.write!(env("RESULTS"), Enum.join([String.trim(status), name, note], "\t") <> "\n", [:append])
        status
      end

    if Enum.any?(results, &(&1 == "FAIL")), do: System.halt(1)
  end

  defp checks do
    [
      {"small write, read and names", &small/1},
      {"existing files are kept unless overwritten", &existing(&1, [])},
      {"existing files are kept, in parts", &existing(&1, @parts)},
      {"one of 8 writers wins", &race(&1, 8, [])},
      {"one of 4 writers wins, in parts", &race(&1, 4, @parts)},
      {"large upload in parts", &large/1},
      {"whole read", &read/1},
      {"filter, take, stream and parallel queries", &queries/1},
      {"deadlines during an upload", &deadlines/1},
      {"killed writer", &killed/1},
      {"partitioned dataset", &dataset/1},
      {"concurrent dataset queries", &dataset_queries/1},
      {"keys are used exactly as given", &keys/1},
      {"files of another program", &foreign/1},
      {"listing more than 1,000 files", &pages/1},
      {"replaced credentials", &credentials/1},
      {"deleting one file", &delete/1},
      {"replaced file is noticed", &replaced/1},
      {"missing file and bucket", &missing/1},
      {"wrong secret key", &secret/1}
    ]
  end

  defp attempt(check, context) do
    case check.(context) do
      {:skip, reason} -> {"skip", reason}
      note when is_binary(note) -> {"ok  ", note}
      _ -> {"ok  ", ""}
    end
  rescue
    error -> {"FAIL", error |> Exception.message() |> String.slice(0, 500)}
  catch
    kind, reason -> {"FAIL", inspect({kind, reason}, limit: 20)}
  end

  defp small(context) do
    columns = [id: Enum.to_list(1..1_000), name: Enum.map(1..1_000, &"né-#{&1}")]

    for name <- ["small.vortex", "a folder/b+c=é&%~#.vortex"] do
      Vortex.write!(object(context, name), columns)
      read = context |> object(name) |> Vortex.read!() |> Array.to_columns!()
      equal!(read, %{"id" => columns[:id], "name" => columns[:name]})
    end
  end

  defp existing(context, opts) do
    key = "existing-#{length(opts)}.vortex"
    :ok = write(context, key, [1], opts)
    equal!(write(context, key, [2], opts), :already_exists)
    equal!(stored(context, key), [1])
    :ok = write(context, key, [3], [overwrite: true] ++ opts)
    equal!(stored(context, key), [3])
  end

  defp race(context, writers, opts) do
    key = "race-#{length(opts)}.vortex"

    results =
      1..writers
      |> Enum.map(&Task.async(fn -> {write(context, key, [&1], opts), &1} end))
      |> Task.await_many(130_000)

    winners = for {:ok, writer} <- results, do: writer
    equal!(winners, stored(context, key))
    equal!(for({code, _} <- results, code != :ok, uniq: true, do: code), [:already_exists])
  end

  defp large(%{client: client} = context) do
    key = context.prefix <> "parts.vortex"

    {time, summary} =
      :timer.tc(fn -> Error.unwrap!(Storage.write(client, key, context.table, @parts)) end)

    {:ok, {:committed, _}} = Storage.reconcile(client, key, summary.write_id)
    File.write!(env("TOTAL"), Integer.to_string(context.total))
    speed(summary.bytes, time)
  end

  defp read(context) do
    file = large_file(context)
    opts = [max_rows: @rows, max_bytes: 1_000_000_000, timeout: 120_000]
    {time, table} = :timer.tc(fn -> Vortex.collect!(file, opts) end)
    equal!({Array.length(table), total(table)}, {@rows, context.total})
    {:ok, [%{bytes: bytes}]} = Storage.list(context.client, context.prefix <> "parts.vortex")
    speed(bytes, time)
  end

  defp queries(context) do
    file = large_file(context)
    equal!(file |> Vortex.take!([@rows - 1, 0, 1_234_567]) |> values(), [@rows, 1, 1_234_568])
    equal!(file |> Vortex.stream!() |> Enum.reduce(0, &(Array.length(&1) + &2)), @rows)

    1..16
    |> Enum.map(fn n ->
      Task.async(fn ->
        first = n * 200_001
        rows = Vortex.filter(file, Vortex.expr(id >= ^first and id < ^(first + 3)))
        equal!(rows |> Vortex.collect!() |> values(), [first, first + 1, first + 2])
      end)
    end)
    |> Task.await_many(60_000)
  end

  # Whatever the caller is told must agree with what is stored.
  defp deadlines(%{client: client} = context) do
    for opts <- [@parts, []], timeout <- [200, 350, 500, 700, 1_000] do
      key = "deadline-#{length(opts)}-#{timeout}.vortex"
      opts = Keyword.put(opts, :timeout, timeout)
      result = Storage.write(client, context.prefix <> key, context.table, opts)
      Process.sleep(500)
      {:ok, objects} = Storage.list(client, context.prefix <> key)
      code = code(result)

      case {code, objects} do
        {:ok, [_]} -> :ok
        {:timeout, []} -> :ok
        {:commit_unknown, _} -> :ok
        _ -> raise "#{key} gave #{inspect(code)} with #{length(objects)} files stored"
      end

      if objects != [],
        do: equal!(Vortex.sum!(Vortex.open!(object(context, key)), :v), context.total)

      code
    end
    |> Enum.frequencies()
    |> inspect()
  end

  defp killed(%{client: client} = context) do
    key = context.prefix <> "killed.vortex"
    writer = spawn(fn -> Storage.write(client, key, context.table, @parts) end)
    Process.sleep(400)
    Process.exit(writer, :kill)
    Process.sleep(1_500)
    equal!(Vortex.Runtime.stats().active_jobs, 0)
    {:ok, objects} = Storage.list(client, key)
    if objects != [], do: {:skip, "the upload finished before it was killed"}
  end

  defp dataset(context) do
    columns = [id: Enum.to_list(1..3_000), k: Enum.map(1..3_000, &rem(&1, 5))]
    Vortex.write!(object(context, "dataset"), columns, partition_by: :k)
    {:ok, session} = Session.new(max_active_jobs: 2)
    dataset = Dataset.open!(object(context, "dataset/"), session: session)
    equal!(length(Dataset.sources(dataset)), 5)
    equal!(dataset |> Vortex.filter(Vortex.expr(k == 3)) |> Vortex.count!(), 600)
    groups = dataset |> Vortex.group_by!(:k, total: {:sum, :id}) |> Array.to_columns!()
    equal!(Enum.sum(groups["total"]), 4_501_500)
  end

  defp dataset_queries(context) do
    dataset = Dataset.open!(object(context, "dataset/"), concurrency: 4)

    1..12
    |> Enum.map(fn n ->
      Task.async(fn ->
        k = rem(n, 5)
        rows = Vortex.filter(dataset, Vortex.expr(k == ^k))
        equal!(Vortex.count!(rows), 600)
        best = dataset |> Vortex.top!(3, desc: :id) |> Array.to_columns!()
        equal!(best["id"], [3_000, 2_999, 2_998])
      end)
    end)
    |> Task.await_many(60_000)
  end

  # Composed and decomposed letters are different keys, although they look the same. A backslash
  # is left to the tests with the emulator, since some servers store it as a slash.
  @names [
    "a b.vortex",
    "100%.vortex",
    "100%25.vortex",
    "a%2Fb.vortex",
    "a+b.vortex",
    "é.vortex",
    "e\u0301.vortex",
    "日本/🎉 👩‍👩‍👧.vortex",
    "k=a:b/x;y,z.vortex",
    "!#$&'()*?@[]{}|^`~\"<>.vortex",
    "deep/er/and/deep/er.vortex"
  ]

  defp keys(%{client: client} = context) do
    folder = context.prefix <> "keys/"
    # A key has at most 1,024 bytes. Servers that store files allow 255 in one part of it.
    long = String.duplicate(String.duplicate("n", 199) <> "/", 5)
    long = binary_part(long, 0, 1_024 - byte_size(folder) - 10) <> "nnn.vortex"
    names = [long | @names]

    for {name, id} <- Enum.with_index(names) do
      key = folder <> name
      Vortex.write!(Storage.object(client, key), id: [id])
      equal!(for(%{key: found} <- Storage.list!(client, key), do: found), [key])
    end

    listed = for %{key: key} <- Storage.list!(client, folder), do: key
    equal!(listed, names |> Enum.map(&(folder <> &1)) |> Enum.sort())

    for {name, id} <- Enum.with_index(names) do
      equal!(stored(context, "keys/" <> name), [id])
      :ok = Storage.delete(client, folder <> name)
      equal!(code(Vortex.open(object(context, "keys/" <> name))), :not_found)
    end

    equal!(Storage.list!(client, folder), [])
  end

  # `s3_live.py` wrote these with boto3. Two have an empty part, which only listing supports.
  defp foreign(%{client: client} = context) do
    folder = context.prefix <> "foreign/"
    given = env("FOREIGN") |> File.read!() |> String.split("\n")
    equal!(for(%{key: key} <- Storage.list!(client, folder), do: key), Enum.sort(given))

    for key <- given do
      case Vortex.open(Storage.object(client, key)) do
        {:ok, file} -> equal!(Vortex.row_count(file), 4)
        {:error, error} -> equal!({error.code, String.contains?(key, "//") or key =~ ~r"/$"}, {:io, true})
      end
    end

    # A name that differs only in its encoding is another key.
    equal!(code(Vortex.open(Storage.object(client, folder <> "old 100%.vortex"))), :not_found)
    "#{length(given)} files"
  end

  @many 1_050

  defp pages(%{client: client} = context) do
    folder = context.prefix <> "many/"
    table = Array.from_columns!(id: [1])

    1..@many
    |> Task.async_stream(
      fn n ->
        key = folder <> String.pad_leading("#{n}", 5, "0") <> ".vortex"
        {:ok, _} = Storage.write(client, key, table, timeout: 60_000)
      end,
      max_concurrency: 24,
      timeout: 120_000
    )
    |> Stream.run()

    listed = Storage.list!(client, folder, timeout: 60_000)
    equal!(length(listed), @many)
    equal!(listed, Enum.sort_by(listed, & &1.key))
    {:error, %Error{code: :resource_limit}} = Storage.list(client, folder, max_objects: 1_000)
    equal!(Dataset.open!(object(context, "many/000"), concurrency: 16) |> Vortex.count!(), 99)

    listed
    |> Task.async_stream(&(:ok = Storage.delete(client, &1.key, timeout: 60_000)), max_concurrency: 24, timeout: 120_000)
    |> Stream.run()

    equal!(Storage.list!(client, folder), [])
  end

  # An open file goes on with the new credentials.
  defp credentials(context) do
    good = {System.fetch_env!("AWS_ACCESS_KEY_ID"), System.fetch_env!("AWS_SECRET_ACCESS_KEY")}
    good = if token = System.get_env("AWS_SESSION_TOKEN"), do: Tuple.insert_at(good, 2, token), else: good
    client = client(credentials: good, cache_bytes: 0)
    file = Vortex.open!(Storage.object(client, context.prefix <> "small.vortex"))

    refused =
      if env("ANY_SECRET") != "true" do
        :ok = Storage.update_credentials(client, {elem(good, 0), "wrong"})
        equal!(code(Vortex.collect(file)), :permission_denied)
      end

    :ok = Storage.update_credentials(client, good)
    equal!(Vortex.count!(file), 1_000)
    equal!(Vortex.collect!(file) |> Array.length(), 1_000)
    if is_nil(refused), do: "the server accepts any secret, so none was refused"
  end

  defp delete(%{client: client} = context) do
    folder = context.prefix <> "delete/"
    names = ["a.vortex", "a.vortex.old", "run_id=abc/a b+c.vortex", "run_id=abc/a b+c%.vortex"]
    for name <- names, do: Vortex.write!(object(context, "delete/" <> name), id: [1])
    files = fn -> for %{key: key} <- Storage.list!(client, folder), do: key end

    Enum.reduce(names, Enum.sort(files.()), fn name, stored ->
      equal!((folder <> name) in stored, true)
      for _ <- 1..2, do: :ok = Storage.delete(client, folder <> name)
      equal!(code(Vortex.open(object(context, "delete/" <> name))), :not_found)
      left = List.delete(stored, folder <> name)
      equal!(Enum.sort(files.()), left)
      left
    end)

    :ok = write(context, "delete/a.vortex", [2], [])
    equal!(stored(context, "delete/a.vortex"), [2])
  end

  defp replaced(context) do
    Vortex.write!(object(context, "replaced.vortex"), id: Enum.to_list(1..200_000))
    client = client(cache_bytes: 0)
    file = Vortex.open!(Storage.object(client, context.prefix <> "replaced.vortex"))
    new = [id: Enum.to_list(200_000..1//-1)]
    Vortex.write!(object(context, "replaced.vortex"), new, overwrite: true)
    equal!(code(Vortex.collect(file)), :source_changed)
  end

  defp missing(context) do
    equal!(code(Vortex.open(object(context, "missing.vortex"))), :not_found)
    elsewhere = client(bucket: "vortex-no-such-bucket-#{System.unique_integer([:positive])}")

    case code(Storage.list(elsewhere, "")) do
      :not_found -> nil
      # Some servers do not say which buckets exist.
      :permission_denied -> "the server refuses access to an unknown bucket"
      other -> raise "listing an unknown bucket gave #{inspect(other)}"
    end
  end

  defp secret(context) do
    if env("ANY_SECRET") == "true" do
      {:skip, "the server accepts any"}
    else
      client = client(credentials: {System.fetch_env!("AWS_ACCESS_KEY_ID"), "wrong"})
      key = context.prefix <> "secret.vortex"

      for result <- [
            Vortex.open(Storage.object(client, context.prefix <> "small.vortex")),
            Vortex.write(Storage.object(client, key), id: [1]),
            Storage.list(client, context.prefix),
            Storage.delete(client, context.prefix <> "small.vortex")
          ],
          do: equal!(code(result), :permission_denied)
    end
  end

  defp client(opts \\ []) do
    [
      backend: :s3,
      endpoint: env("ENDPOINT"),
      bucket: env("BUCKET"),
      region: env("REGION"),
      allow_http: String.starts_with?(env("ENDPOINT"), "http://")
    ]
    |> Keyword.merge(opts)
    |> Storage.new!()
  end

  # Without a cache, so that every read reaches the server.
  defp large_file(context),
    do: Vortex.open!(Storage.object(client(cache_bytes: 0), context.prefix <> "parts.vortex"))

  defp object(context, key), do: Storage.object(context.client, context.prefix <> key)

  defp write(context, key, ids, opts) do
    table = Array.from_columns!(id: ids)
    code(Storage.write(context.client, context.prefix <> key, table, opts))
  end

  defp stored(context, key) do
    context |> object(key) |> Vortex.read!() |> Array.to_columns!() |> Map.fetch!("id")
  end

  # The ids of rows whose value belongs to their id.
  defp values(table) do
    columns = Array.to_columns!(table)
    equal!(columns["v"], Enum.map(columns["id"], &value/1))
    columns["id"]
  end

  defp value(id), do: :erlang.phash2(id, 4_000_000_000)
  defp total(table), do: table |> Array.child!("v") |> Array.sum!()
  defp code({:error, %Error{code: code}}), do: code
  defp code({:ok, _}), do: :ok
  defp env(name), do: System.fetch_env!("VORTEX_S3_" <> name)
  defp speed(bytes, time), do: "#{div(bytes, 1_000_000)} MB, #{div(bytes, max(time, 1))} MB/s"

  defp equal!(value, value), do: :ok

  defp equal!(actual, expected),
    do: raise("got #{inspect(actual, limit: 10)}, expected #{inspect(expected, limit: 10)}")
end

VortexS3Live.run()
