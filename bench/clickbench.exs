# Runs queries of ClickBench with this library and with DuckDB.
#
#   MIX_ENV=prod mix compile --force
#   VORTEX_PYTHON=.venv/bin/python MIX_ENV=prod mix run --no-compile bench/clickbench.exs [options]
#
# Options:
#   --rounds N     Times each layer runs, in turns (default: 3)
#   --samples N    Measured calls per query and round (default: 5)
#   --data DIR     Where to keep the files, 220 MB (default: tmp/bench-public)
#   --summary PATH Also write the results as Markdown
#
# The data is the first of the 100 parts of ClickBench, a million rows and 105 columns, as upstream
# publishes it for its own benchmarks. Python converts it to one Vortex file, with the defaults of
# upstream's writer. The numbers of the queries are those of upstream, which count from 0.
#
# Layers, with the same number of workers:
#   elixir         - this library, on the Vortex file
#   duckdb_vortex  - DuckDB with its Vortex extension, on the same file
#   duckdb_parquet - DuckDB on the Parquet file
#
# The files are in the page cache of the system, and stay open or not as each library does. Times
# include the conversion of the result to terms or Python values. Every layer must return the same
# values in the columns that `check` names, which leaves out those that depend on how ties are
# ordered.

defmodule VortexBenchClickBench do
  import Vortex.Expr, except: [inspect: 2]
  alias Vortex.Array

  @warmup 1
  @layers ~w(elixir duckdb_vortex duckdb_parquet)
  @limits [max_rows: 10_000_000, max_bytes: 4_000_000_000, timeout: 600_000]
  @groups [max_rows: 10_000_000, max_bytes: 4_000_000_000, timeout: 600_000]
  @memory [max_bytes: 4_000_000_000, timeout: 600_000]
  @url "https://pub-3ba949c0f0354ac18db1f0f14f0a2c52.r2.dev/clickbench/parquet_many/hits_0.parquet"
  @sha256 "5664d73483547d991e70750772bf723ec6895c221356ab996fccd0076d290ee4"

  def run(argv) do
    {opts, []} =
      OptionParser.parse!(argv,
        strict: [rounds: :integer, samples: :integer, data: :string, summary: :string]
      )

    {:ok, _} = Application.ensure_all_started(:vortex)
    python = System.get_env("VORTEX_PYTHON") || raise "set VORTEX_PYTHON, see CONTRIBUTING.md"
    check_nif!()
    data = Path.expand(opts[:data] || "tmp/bench-public")
    File.mkdir_p!(data)
    {vortex, parquet} = prepare(data, python)

    samples = opts[:samples] || 5
    queries = queries()
    spec = Path.join(data, "clickbench.json")

    File.write!(
      spec,
      Jason.encode!(%{
        warmup: @warmup,
        samples: samples,
        queries: for({name, sql, check, _} <- queries, do: %{name: name, sql: sql, check: check})
      })
    )

    workers = Vortex.Runtime.stats().worker_threads
    env = [{"VORTEX_BENCH_WORKERS", "#{workers}"}]
    file = Vortex.open!(vortex)

    results =
      for round <- 1..(opts[:rounds] || 3), reduce: [] do
        results ->
          IO.puts("Round #{round}...")
          ours = Enum.map(queries, &elixir(&1, file, samples))
          args = ["bench/clickbench.py", "run", spec, vortex, parquet]

          theirs =
            python
            |> command!(args, env)
            |> String.split("\n", trim: true)
            |> Enum.map(&Jason.decode!/1)

          results ++ ours ++ theirs
      end

    verify!(results)
    report = report(queries, results, workers, [vortex, parquet])
    IO.puts("\n" <> report)
    if path = opts[:summary], do: File.write!(path, report)
  end

  # Each is {number and name, SQL of upstream with names for its columns, columns to compare, function}.
  defp queries do
    [
      {"1 count, number filter", ~s|SELECT COUNT(*) AS c FROM hits WHERE "AdvEngineID" <> 0|,
       ["c"],
       fn file -> %{"c" => file |> where(neq(col("AdvEngineID"), 0)) |> Vortex.count!()} end},
      {"2 three aggregates",
       ~s|SELECT SUM("AdvEngineID") AS s, COUNT(*) AS c, AVG("ResolutionWidth") AS a FROM hits|,
       ["s", "c", "a"],
       &Vortex.aggregate!(&1, [
         {"s", {:sum, "AdvEngineID"}},
         {"c", :count},
         {"a", {:mean, "ResolutionWidth"}}
       ])},
      {"4 distinct numbers", ~s|SELECT COUNT(DISTINCT "UserID") AS u FROM hits|, ["u"],
       &Vortex.aggregate!(&1, [{"u", {:count_distinct, "UserID"}}], @memory)},
      {"5 distinct text", ~s|SELECT COUNT(DISTINCT "SearchPhrase") AS u FROM hits|, ["u"],
       &Vortex.aggregate!(&1, [{"u", {:count_distinct, "SearchPhrase"}}], @memory)},
      {"8 distinct per region",
       ~s|SELECT "RegionID", COUNT(DISTINCT "UserID") AS u FROM hits GROUP BY "RegionID" ORDER BY u DESC LIMIT 10|,
       ["u"], &group(&1, "RegionID", [{"u", {:count_distinct, "UserID"}}], "u")},
      {"9 aggregates per region",
       ~s|SELECT "RegionID", SUM("AdvEngineID"), COUNT(*) AS c, AVG("ResolutionWidth"), COUNT(DISTINCT "UserID") FROM hits GROUP BY "RegionID" ORDER BY c DESC LIMIT 10|,
       ["c"],
       &group(
         &1,
         "RegionID",
         [
           {"s", {:sum, "AdvEngineID"}},
           {"c", :count},
           {"a", {:mean, "ResolutionWidth"}},
           {"u", {:count_distinct, "UserID"}}
         ],
         "c"
       )},
      {"12 groups by text",
       ~s|SELECT "SearchPhrase", COUNT(*) AS c FROM hits WHERE "SearchPhrase" <> '' GROUP BY "SearchPhrase" ORDER BY c DESC LIMIT 10|,
       ["c"],
       &(&1 |> where(neq(col("SearchPhrase"), "")) |> group("SearchPhrase", [{"c", :count}], "c"))},
      {"15 many groups by number",
       ~s|SELECT "UserID", COUNT(*) AS c FROM hits GROUP BY "UserID" ORDER BY c DESC LIMIT 10|,
       ["c"], &group(&1, "UserID", [{"c", :count}], "c")},
      {"16 many groups by two keys",
       ~s|SELECT "UserID", "SearchPhrase", COUNT(*) AS c FROM hits GROUP BY "UserID", "SearchPhrase" ORDER BY c DESC LIMIT 10|,
       ["c"], &group(&1, ["UserID", "SearchPhrase"], [{"c", :count}], "c")},
      {"19 one user", ~s|SELECT "UserID" FROM hits WHERE "UserID" = 435090932899640449|,
       ["UserID"],
       &(&1
         |> where(eq(col("UserID"), 435_090_932_899_640_449))
         |> Vortex.select(["UserID"])
         |> Vortex.collect!(@limits))},
      {"20 count, text search", ~s|SELECT COUNT(*) AS c FROM hits WHERE "URL" LIKE '%google%'|,
       ["c"],
       fn file -> %{"c" => file |> where(contains(col("URL"), "google")) |> Vortex.count!()} end},
      {"21 text search, groups",
       ~s|SELECT "SearchPhrase", MIN("URL"), COUNT(*) AS c FROM hits WHERE "URL" LIKE '%google%' AND "SearchPhrase" <> '' GROUP BY "SearchPhrase" ORDER BY c DESC LIMIT 10|,
       ["c"],
       &(&1
         |> where(all_of(contains(col("URL"), "google"), neq(col("SearchPhrase"), "")))
         |> group("SearchPhrase", [{"m", {:min, "URL"}}, {"c", :count}], "c"))},
      {"23 first rows, all columns",
       ~s|SELECT * FROM hits WHERE "URL" LIKE '%google%' ORDER BY "EventTime" LIMIT 10|,
       ["EventTime"],
       &(&1 |> where(contains(col("URL"), "google")) |> Vortex.top!(10, "EventTime", @memory))},
      {"25 first texts",
       ~s|SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" <> '' ORDER BY "SearchPhrase" LIMIT 10|,
       ["SearchPhrase"],
       &(&1
         |> where(neq(col("SearchPhrase"), ""))
         |> Vortex.select(["SearchPhrase"])
         |> Vortex.top!(10, "SearchPhrase", @memory))},
      {"29 ninety sums",
       "SELECT #{Enum.map_join(0..89, ", ", &~s[SUM("ResolutionWidth" + #{&1}) AS s#{&1}])} FROM hits",
       for(n <- 0..89, do: "s#{n}"),
       fn file ->
         Vortex.aggregate!(
           file,
           for(n <- 0..89, do: {"s#{n}", {:sum, add(cast(col("ResolutionWidth"), :i64), n)}})
         )
       end},
      {"33 many groups by long text",
       ~s|SELECT "URL", COUNT(*) AS c FROM hits GROUP BY "URL" ORDER BY c DESC LIMIT 10|, ["c"],
       &group(&1, "URL", [{"c", :count}], "c")},
      {"36 pages of one site",
       ~s|SELECT "URL", COUNT(*) AS c FROM hits WHERE "CounterID" = 62 AND "EventDate" >= '2013-07-01' AND "EventDate" <= '2013-07-31' AND "DontCountHits" = 0 AND "IsRefresh" = 0 AND "URL" <> '' GROUP BY "URL" ORDER BY c DESC LIMIT 10|,
       ["c"],
       &(&1
         |> where(
           all_of([site(~N[2013-07-01 00:00:00], ~N[2013-07-31 00:00:00]), neq(col("URL"), "")])
         )
         |> group("URL", [{"c", :count}], "c"))},
      {"42 views per minute",
       ~s|SELECT DATE_TRUNC('minute', "EventTime") AS m, COUNT(*) AS c FROM hits WHERE "CounterID" = 62 AND "EventDate" >= '2013-07-14' AND "EventDate" <= '2013-07-15' AND "IsRefresh" = 0 AND "DontCountHits" = 0 GROUP BY m ORDER BY m LIMIT 10 OFFSET 1000|,
       ["m", "c"],
       fn file ->
         file
         |> where(site(~N[2013-07-14 00:00:00], ~N[2013-07-15 00:00:00]))
         |> Vortex.group_by!(
           [{"m", time_bucket(col("EventTime"), 1, :minute)}],
           [{"c", :count}],
           [order_by: "m", limit: 1010] ++ @groups
         )
         |> Array.slice!(1000, 10)
       end}
    ]
  end

  defp where(source, condition), do: Vortex.filter(source, condition)

  defp group(source, keys, aggregates, order),
    do:
      Vortex.group_by!(source, keys, aggregates, [order_by: [desc: order], limit: 10] ++ @groups)

  defp site(from, to) do
    all_of([
      eq(col("CounterID"), 62),
      gte(col("EventDate"), from),
      lte(col("EventDate"), to),
      eq(col("DontCountHits"), 0),
      eq(col("IsRefresh"), 0)
    ])
  end

  defp elixir({name, _sql, check, query}, file, samples) do
    read = fn ->
      case query.(file) do
        %Array{} = array -> Array.to_columns!(array)
        values -> values
      end
    end

    # Each call runs in its own process, so that its memory is released before the next.
    [{_, result} | _] =
      runs =
      for _ <- 1..(@warmup + samples),
          do: Task.await(Task.async(fn -> :timer.tc(read) end), :infinity)

    %{
      "query" => name,
      "layer" => "elixir",
      "checks" => Enum.map(check, &values(result, &1)),
      "times" => runs |> Enum.drop(@warmup) |> Enum.map(&elem(&1, 0))
    }
  end

  defp values(%{} = result, name),
    do: result |> Map.fetch!(name) |> List.wrap() |> Enum.map(&plain/1)

  defp values(columns, name) do
    {_, values} = List.keyfind(columns, name, 0)
    Enum.map(values, &plain/1)
  end

  # As Python writes them.
  defp plain(%NaiveDateTime{} = time),
    do: time |> NaiveDateTime.truncate(:second) |> NaiveDateTime.to_iso8601()

  defp plain(value), do: value

  defp verify!(results) do
    for {name, [first | rest]} <- Enum.group_by(results, & &1["query"]), other <- rest do
      if not same?(first["checks"], other["checks"]) do
        raise "#{name}: #{first["layer"]} returned #{inspect(first["checks"])}, " <>
                "#{other["layer"]} #{inspect(other["checks"])}"
      end
    end
  end

  defp same?([_ | _] = a, [_ | _] = b) when length(a) == length(b),
    do: a |> Enum.zip(b) |> Enum.all?(fn {a, b} -> same?(a, b) end)

  defp same?(a, b) when is_float(a) and is_float(b), do: abs(a - b) <= 1.0e-9 * abs(a)
  defp same?(a, b), do: a == b

  defp prepare(data, python) do
    parquet = Path.join(data, "hits_0.parquet")
    vortex = Path.join(data, "hits_0.vortex")

    if not File.exists?(parquet) do
      IO.puts("Downloading #{@url}")
      {_, 0} = System.cmd("curl", ["-fsSL", "--retry", "3", "-o", parquet <> ".part", @url])
      File.rename!(parquet <> ".part", parquet)
    end

    if sha256(parquet) != @sha256, do: raise("#{parquet} does not have SHA-256 #{@sha256}")

    if not File.exists?(vortex) do
      command!(python, ["bench/public.py", "convert", parquet, vortex <> ".part"], [])
      File.rename!(vortex <> ".part", vortex)
    end

    {vortex, parquet}
  end

  # A debug library would make the comparison worthless.
  defp check_nif! do
    loaded = Application.app_dir(:vortex, "priv/native/vortex_nif.so")

    if sha256(loaded) != sha256("native/vortex_nif/target/release/libvortex_nif.so") do
      raise "#{loaded} is not the current release build; run MIX_ENV=prod mix compile --force"
    end
  end

  defp report(queries, results, workers, files) do
    times = Enum.group_by(results, &{&1["query"], &1["layer"]}, & &1["times"])

    rows =
      for {name, _, _, _} <- queries do
        [ours, vortex, parquet] =
          for layer <- @layers, do: times[{name, layer}] |> Enum.concat() |> median()

        [name] ++
          Enum.map([ours, vortex, parquet], &format(&1 / 1000, "")) ++
          [format(ours / vortex, "x"), format(ours / parquet, "x")]
      end

    header = ["Query"] ++ @layers ++ ["elixir / duckdb_vortex", "elixir / duckdb_parquet"]
    rule = ["---"] ++ List.duplicate("---:", length(header) - 1)
    table = Enum.map_join([header, rule | rows], "\n", &"| #{Enum.join(&1, " | ")} |")
    sizes = Enum.map_join(files, "\n", &"- #{Path.basename(&1)}: #{File.stat!(&1).size} bytes")

    """
    # ClickBench, one part of 100

    Medians in milliseconds, from `bench/clickbench.exs`, which describes the layers. \
    #{workers} workers, Elixir #{System.version()}, OTP #{System.otp_release()}.

    #{table}

    #{sizes}
    """
  end

  defp format(value, unit), do: :erlang.float_to_binary(value / 1, decimals: 2) <> unit

  defp median(values) do
    sorted = Enum.sort(values)
    count = length(sorted)
    (Enum.at(sorted, div(count - 1, 2)) + Enum.at(sorted, div(count, 2))) / 2
  end

  defp command!(program, args, env) do
    case System.cmd(program, args, env: env) do
      {output, 0} -> output
      {output, status} -> raise "#{program} exited with status #{status}: #{output}"
    end
  end

  defp sha256(path) do
    path
    |> File.stream!(1_048_576)
    |> Enum.reduce(:crypto.hash_init(:sha256), &:crypto.hash_update(&2, &1))
    |> :crypto.hash_final()
    |> Base.encode16(case: :lower)
  end
end

VortexBenchClickBench.run(System.argv())
