# Getting started

[Vortex](https://vortex.dev) is a columnar file format. Like Parquet, it stores each column
separately and compressed, so a query reads only the columns and rows it needs. This library
reads, queries and writes Vortex files from Elixir.

## Install

Add the package to `mix.exs` and run `mix deps.get`:

```elixir
{:vortex, "~> 0.1.0"}
```

The [README](README.md#installation) lists the platforms with a precompiled library.

## Write a file

Give `Vortex.write/3` a path and your columns:

```elixir
:ok =
  Vortex.write("requests.vortex",
    id: 1..6,
    status: [200, 500, nil, 503, 200, 404],
    duration_ms: [11, 72, 4, 95, 18, 7],
    path: ["/", "/login", "/", "/login", "/about", "/missing"],
    day: List.duplicate(~D[2026-12-20], 3) ++ List.duplicate(~D[2026-12-21], 3)
  )
```

A list of maps works too:

```elixir
:ok = Vortex.write("users.vortex", [%{id: 1, name: "ada"}, %{id: 2, name: nil}])
```

Maps may be nested, and dates, decimals and atoms work as values. When some rows leave out a key,
pass `missing: nil` to store nulls there.

An existing file is an error unless you pass `overwrite: true`.

## Read it

```elixir
table = Vortex.read!("requests.vortex")
```

The result is a `Vortex.Array`: a table in native memory. Convert it when you need Elixir
values. Column names come back as strings.

```elixir
alias Vortex.Array

[1, 2, 3, 4, 5, 6] = Array.to_columns!(table)["id"]
[%{"id" => 1, "status" => 200, "day" => ~D[2026-12-20]} | _] = Array.to_rows!(table)
```

Converting is often the slowest step, so read only what you need.

## Read only what you need

`:columns`, `:where` and `:limit` run in the native engine, which skips data that cannot match.
`Vortex.expr/1` is a macro, so it needs `require Vortex`:

```elixir
require Vortex

errors =
  Vortex.read!("requests.vortex",
    columns: [:id, :path],
    where: Vortex.expr(status >= 500),
    limit: 100
  )

[%{"id" => 2, "path" => "/login"}, %{"id" => 4, "path" => "/login"}] = Array.to_rows!(errors)
```

Inside `Vortex.expr/1` a bare name is a column. Write `^` before an Elixir variable:

```elixir
slow = 50
condition = Vortex.expr(duration_ms > ^slow or path in ["/about", "/missing"])

[2, 4, 5, 6] =
  Vortex.read!("requests.vortex", where: condition) |> Array.to_columns!() |> Map.get("id")
```

As in SQL, comparing a missing value gives neither true nor false, so `status != 200` leaves out
rows without a status. Ask for them with `is_nil(status)`.

Columns can be renamed or computed:

```elixir
table =
  Vortex.read!("requests.vortex",
    columns: [:id, seconds: Vortex.expr(duration_ms / 1000)],
    limit: 1
  )

[%{"id" => 1, "seconds" => 0.011}] = Array.to_rows!(table)
```

## Run several queries on one file

`Vortex.with_file!/2` opens a file, passes it to your function and closes it afterwards. Queries
are built in steps, and nothing is read until a function asks for a result:

```elixir
Vortex.with_file!("requests.vortex", fn file ->
  6 = Vortex.row_count(file)
  {"status", {:nullable, :i64}} = List.keyfind(Vortex.schema(file), "status", 0)

  errors = Vortex.filter(file, Vortex.expr(status >= 500))

  2 = Vortex.count!(errors)
  95 = Vortex.max!(errors, :duration_ms)

  [2, 4] =
    errors |> Vortex.select([:id]) |> Vortex.collect!() |> Array.to_columns!() |> Map.get("id")
end)
```

Columns can be added or renamed while keeping the others, and `Vortex.top/4` returns the best
rows without holding the rest in memory:

```elixir
Vortex.with_file!("requests.vortex", fn file ->
  requests =
    file
    |> Vortex.rename(duration_ms: :ms)
    |> Vortex.with_columns(slow: Vortex.expr(ms > 50))

  2 = requests |> Vortex.filter(Vortex.expr(slow)) |> Vortex.count!()

  [%{id: 4, ms: 95}, %{id: 2, ms: 72}] =
    requests |> Vortex.select([:id, :ms]) |> Vortex.top!(2, desc: :ms) |> Array.to_rows!(keys: :atoms)
end)
```

## Group and summarize

`Vortex.group_by/4` returns a table with one row per group. Name each result and say what it
computes:

```elixir
Vortex.with_file!("requests.vortex", fn file ->
  [%{"day" => ~D[2026-12-20], "requests" => 3, "slowest" => 72}, %{"requests" => 3}] =
    file
    |> Vortex.group_by!(:day, [requests: :count, slowest: {:max, :duration_ms}], order_by: :day)
    |> Array.to_rows!()

  # Without groups: one map for all rows, read in one pass.
  %{requests: 6, average: 34.5} =
    Vortex.aggregate!(file, requests: :count, average: {:mean, :duration_ms})
end)
```

Other functions include medians and other quantiles, distinct counts and standard deviations, and
each can have a condition of its own:

```elixir
Vortex.with_file!("requests.vortex", fn file ->
  %{median: 14.5, paths: 4, errors: 2} =
    Vortex.aggregate!(file,
      median: {:median, :duration_ms},
      paths: {:count_distinct, :path},
      errors: {:count, where: Vortex.expr(status >= 500)}
    )
end)
```

A key can be computed. For a timestamp column `at`, use `[day: Vortex.expr(date(at))]`,
`[month: Vortex.expr(start_of(at, :month))]` or `[slot: Vortex.expr(time_bucket(at, 15, :minute))]`.
See `Vortex.aggregate/3` for all functions.

## Read by row number

If you know the row numbers, counted from zero, `Vortex.take/3` fetches just those rows:

```elixir
Vortex.with_file!("requests.vortex", fn file ->
  [4, 1] = file |> Vortex.take!([3, 0]) |> Array.to_columns!() |> Map.get("id")
end)
```

## Work with files larger than memory

`Vortex.read/2` and `Vortex.collect/2` return an error when a result has more than 1,000,000 rows
or 64 MiB, so that a large file cannot fill the memory by accident. Raise `:max_rows` and
`:max_bytes`, or stream the result in batches:

```elixir
207 =
  Vortex.with_file!("requests.vortex", fn file ->
    file
    |> Vortex.select([:duration_ms])
    |> Vortex.stream!(batch_size: 10_000)
    |> Enum.reduce(0, fn batch, total ->
      total + Enum.sum(Array.to_columns!(batch)["duration_ms"])
    end)
  end)
```

When you need each row in Elixir, `Vortex.stream_rows!/2` gives them one by one:

```elixir
95 =
  Vortex.with_file!("requests.vortex", fn file ->
    file |> Vortex.stream_rows!(keys: :atoms) |> Stream.map(& &1.duration_ms) |> Enum.max()
  end)
```

Writing streams as well. A stream of maps is written in batches of 10,000 rows:

```elixir
:ok = Vortex.write("numbers.vortex", Stream.map(1..100_000, &%{id: &1, even: rem(&1, 2) == 0}))
```

A stream may also hold batches: columns, lists of rows or a `Vortex.Array` each.

A query can be written directly, for example to extract part of a file:

```elixir
Vortex.with_file!("requests.vortex", fn file ->
  :ok = Vortex.write("errors.vortex", Vortex.filter(file, Vortex.expr(status >= 500)))
end)
```

## Query many files

`Vortex.Dataset` treats many files as one table and reads several at a time:

```elixir
for day <- [20, 21] do
  :ok = Vortex.write("log-#{day}.vortex", day: [day, day], hits: [1, 2])
end

logs = Vortex.Dataset.open!("log-*.vortex")

4 = Vortex.count!(logs)
3 = logs |> Vortex.filter(Vortex.expr(day == 21)) |> Vortex.sum!(:hits)
```

To split a large table yourself, write it with `:partition_by`. Each value gets a folder, and a
filter on that column opens only the files that it needs:

```elixir
:ok =
  Vortex.write("sales", [%{year: 2025, amount: 5}, %{year: 2026, amount: 7}], partition_by: :year)

true = File.exists?("sales/year=2025/part-0.vortex")

sales = Vortex.Dataset.open!("sales")
["amount", "year"] = Vortex.columns(sales)
7 = sales |> Vortex.filter(Vortex.expr(year == 2026)) |> Vortex.sum!(:amount)
```

When newer files have columns that older ones lack, open the dataset with `missing: nil`. Folder
names that all look like numbers or dates become numbers or dates, so `code=007` reads as `7`; pass
`partition_columns: [code: :utf8]` to keep the text.

## Choose the types

Types are inferred: whole numbers become `:i64` and floats `:f64`. A column containing `nil` is
nullable. State the types when you want smaller integers, or a column that must allow missing
values:

```elixir
:ok =
  Vortex.write("typed.vortex", [id: [1, 2], status: [200, 404]],
    schema: [id: :u64, status: {:nullable, :u16}]
  )

[{"id", :u64}, {"status", {:nullable, :u16}}] =
  Vortex.with_file!("typed.vortex", &Vortex.schema/1)
```

A streamed write takes its types from the first batch. A stream of rows lets every column hold
`nil`; for a stream of batches, state a schema if a later batch may hold `nil` where the first has none. `Vortex.DType` lists all types, including lists, structs, decimals,
timestamps and UUIDs.

## Handle errors

Functions return `{:ok, result}` or `{:error, %Vortex.Error{}}`, and those ending in `!` raise
the error. Match on `:code`:

```elixir
{:error, %Vortex.Error{code: :already_exists}} = Vortex.write("typed.vortex", id: [1])
```

## Where to go next

- `Vortex` has every reading, querying and writing function, and `Vortex.Array` those for tables
  in memory.
- `Vortex.Storage` reads and writes over HTTP and S3. See
  [remote storage](remote_and_python_migration.md).
- `Vortex.Explorer`, `Vortex.Nx` and `Vortex.Arrow` exchange data with other libraries.
- [Operations](operations.md) covers limits, timeouts and concurrency in production, and
  [troubleshooting](troubleshooting.md) common problems. [Errors](errors.md) explains every code.
- [When to use Vortex](choosing.md) compares it with Explorer, DuckDB, Parquet and plain lists.
