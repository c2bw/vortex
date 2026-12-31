defmodule Vortex do
  @moduledoc """
  Reads, queries and writes [Vortex](https://vortex.dev) columnar files.

  Write a table from columns or rows:

      Vortex.write!("events.vortex", id: 1..4, status: [200, 500, nil, 503])

  Read it, or only the part you need. Filters and column choices run in the native engine and
  skip data that cannot match:

      require Vortex

      Vortex.read!("events.vortex", columns: [:id], where: Vortex.expr(status >= 500))
      |> Vortex.Array.to_rows!()
      #=> [%{"id" => 2}, %{"id" => 4}]

  Open the file to run several queries, or one that does not fit in memory:

      Vortex.with_file!("events.vortex", fn file ->
        errors = Vortex.filter(file, Vortex.expr(status >= 500))
        {:ok, total} = Vortex.count(errors)

        errors
        |> Vortex.stream!(batch_size: 10_000)
        |> Enum.each(&handle_batch/1)
      end)

  ## Results

  Reads return a `Vortex.Array`: a native table that Elixir processes share without copying.
  Convert it with `Vortex.Array.to_rows!/2` or `to_columns!/2`, or hand it to `Vortex.Nx` or
  `Vortex.Explorer`. Filter and select before converting, because Elixir terms take far more
  memory than native columns.

  `read/2` and `collect/2` return an error rather than fill the memory: a result may hold
  1,000,000 rows and 64 MiB unless `:max_rows` and `:max_bytes` say otherwise. `stream!/2` has
  no such limit.

  ## Errors

  Functions return `{:ok, result}` or `{:error, %Vortex.Error{}}`. Those ending in `!` raise the
  error instead.
  """

  import Kernel, except: [min: 2, max: 2]

  alias Vortex.{
    Array,
    Batches,
    Dataset,
    DType,
    Error,
    Expr,
    File,
    Native,
    Options,
    Request,
    Scan,
    Session,
    Storage,
    Telemetry
  }

  # For batches that are in memory already, whose size a limit would not protect.
  @any_size 0x7FFFFFFFFFFFFFFF

  @type source :: Path.t() | {:binary, binary()} | {:object, Storage.t(), String.t()}

  @typedoc "What a query can start from."
  @type queryable :: File.t() | Dataset.t() | Scan.t()

  @typedoc "What `write/3` accepts as a table: native, by column or by row."
  @type table ::
          Array.t()
          | %{Array.name() => Array.column()}
          | [{Array.name(), Array.column()}]
          | [%{Array.name() => term()}]

  @typedoc "What to group by: a field, or a name for a computed key."
  @type key :: String.t() | atom() | {String.t() | atom(), Expr.t()}

  @typedoc "Names for the results of `aggregate/3` and `group_by/4`, and what to compute."
  @type aggregates ::
          [{String.t() | atom(), aggregate()}] | %{(String.t() | atom()) => aggregate()}

  @typedoc """
  The number of rows, or a function of a column. A last element `[where: condition]` limits it
  to some rows.
  """
  @type aggregate ::
          :count
          | {:count, [where: Expr.t()]}
          | {aggregate_function(), String.t() | atom() | Expr.t()}
          | {aggregate_function(), String.t() | atom() | Expr.t(), [where: Expr.t()]}
          | {:quantile, String.t() | atom() | Expr.t(), number()}
          | {:quantile, String.t() | atom() | Expr.t(), number(), [where: Expr.t()]}

  @typedoc "The functions of `aggregate/3`."
  @type aggregate_function ::
          :count
          | :null_count
          | :count_distinct
          | :sum
          | :mean
          | :median
          | :stddev
          | :variance
          | :min
          | :max
          | :first
          | :last

  @doc "Opens a local path or immutable file bytes with a `:timeout` in milliseconds."
  @spec open(source(), keyword()) :: {:ok, File.t()} | {:error, Error.t()}
  def open(source, opts \\ []) do
    {session, opts} = Keyword.pop(opts, :session)

    with {:ok, opts} <- session_options(session, opts) do
      timeout = Options.request!(opts)[:timeout]
      open_source(source, timeout, session)
    end
  end

  defp open_source(source, timeout, session) do
    case source do
      {:binary, bytes}
      when is_binary(bytes) and is_nil(session) and byte_size(bytes) <= 64 * 1024 * 1024 ->
        Telemetry.span(:open, :binary, fn ->
          with {:ok, opened} <- Error.translate(Native.file_open_buffer_sync(bytes), :open) do
            {:ok, File.new(opened, :binary, nil, nil)}
          end
        end)

      {:binary, bytes} when is_binary(bytes) ->
        open_with(:binary, timeout, session, nil, &Native.file_open_buffer(bytes, &1, &2))

      {:object, %Storage{} = client, key} when is_binary(key) ->
        session = session || client.session

        open_with(
          client.backend,
          timeout,
          session,
          client,
          &Native.file_open_object(client.reference, key, &1, &2)
        )
        |> Error.at(key)

      path when is_binary(path) ->
        path = Options.path!(path)

        open_with(:local, timeout, session, nil, &Native.file_open_path(path, &1, &2))
        |> Error.at(path)
        |> explain_path(path)

      _ ->
        raise ArgumentError, "expected a local path, {:binary, bytes}, or Storage.object/2"
    end
  end

  defp explain_path({:error, %Error{code: code}} = error, path) when code in [:not_found, :io] do
    cond do
      path =~ ~r{\A[a-z0-9]+://}i -> Error.with_hint(error, "open URLs with Vortex.Storage")
      String.starts_with?(path, "~") -> Error.with_hint(error, "expand ~ with Path.expand/1")
      Elixir.File.dir?(path) -> Error.with_hint(error, "the path is a folder")
      true -> error
    end
  end

  defp explain_path(result, _path), do: result

  @doc "Opens a file or raises a typed error."
  @spec open!(source(), keyword()) :: File.t()
  def open!(source, opts \\ []), do: Error.unwrap!(open(source, opts))

  @doc "Opens a file for the duration of a callback."
  @spec with_file!(source(), keyword(), (File.t() -> result)) :: result when result: var
  def with_file!(source, opts \\ [], fun) when is_function(fun, 1) do
    file = open!(source, opts)

    try do
      fun.(file)
    after
      close(file)
    end
  end

  @doc "Closes the file for all aliases. Calling close again succeeds."
  @spec close(File.t()) :: :ok | {:error, Error.t()}
  def close(%File{reference: reference}) do
    case Native.file_close(reference) do
      {:ok, :ok} -> :ok
      error -> Error.translate(error, :close)
    end
  end

  @doc "Returns the ordered schema of a file or dataset, or the dtype when it is not a table."
  @spec schema(File.t() | Dataset.t()) :: DType.fields() | DType.t()
  def schema(%File{dtype: dtype}), do: DType.fields(dtype)
  def schema(%Dataset{schema: schema}), do: schema

  @doc """
  Reads the metadata that a program attached to a file, as a map of names to binaries.

      Vortex.write!("events.vortex", rows, metadata: %{source: "sensor-7", version: "3"})
      Vortex.with_file!("events.vortex", &Vortex.metadata/1)
      #=> {:ok, %{"source" => "sensor-7", "version" => "3"}}

  A file holds up to 16 entries. Opening it does not read them. Options: `:max_bytes`, the most
  to read (16 MiB), and `:timeout`.
  """
  @spec metadata(File.t(), keyword()) :: {:ok, %{String.t() => binary()}} | {:error, Error.t()}
  def metadata(%File{} = file, opts \\ []) do
    opts = Options.request!(opts, max_bytes: 16 * 1024 * 1024)
    max_bytes = Options.uint!(opts[:max_bytes], :max_bytes)
    submit = &Native.file_metadata(file.reference, max_bytes, &1, &2)

    Telemetry.with_storage(file.storage, :metadata, fn ->
      with {:ok, entries} <-
             Request.call(:metadata, opts[:timeout], submit, :timeout, file.session),
           do: {:ok, Map.new(entries)}
    end)
  end

  @doc "Reads the metadata of a file or raises a typed error. See `metadata/2`."
  @spec metadata!(File.t(), keyword()) :: %{String.t() => binary()}
  def metadata!(file, opts \\ []), do: Error.unwrap!(metadata(file, opts))

  @doc "Returns the cached total number of rows."
  @spec row_count(File.t()) :: non_neg_integer()
  def row_count(%File{row_count: rows}), do: rows

  @doc """
  Describes the persisted layout of a file from its footer, without reading any segment
  payload.

  Returns `{:ok, map}` with `:rows`, `:segment_count`, `:segment_bytes`, `:footer_bytes`,
  `:statistics` (a list of `{field_path, [{aggregate, :exact | :inexact, value}]}`),
  `:layout` (a tree of nodes with `:id`, `:name`, `:encoding`, `:dtype`, `:rows`,
  `:metadata`, `:segments` as `{id, offset, length}`, `:children` and `:truncated`),
  `:truncated` (`nil`, `:depth` or `:nodes`) and `:edition`. The pinned footer does not
  record the writer edition, so `:edition` is `:unavailable`.

  This is the file as stored. `Vortex.Array.tree/2` describes an array after execution,
  which may use different encodings.

  Options: `:max_depth` (default 16, at most 256) and `:max_nodes` (default 1,000, at most
  100,000). Node IDs are scoped to one call.
  """
  @spec layout(File.t(), keyword()) :: {:ok, map()} | {:error, Error.t()}
  def layout(%File{reference: reference}, opts \\ []) do
    opts = Options.validate!(opts, max_depth: 16, max_nodes: 1_000)
    depth = Options.uint!(opts[:max_depth], :max_depth, 1, 256)
    nodes = Options.uint!(opts[:max_nodes], :max_nodes, 1, 100_000)
    Error.translate(Native.file_layout(reference, depth, nodes), :layout)
  end

  @doc "Returns the field names of a file or dataset in schema order."
  @spec columns(File.t() | Dataset.t()) :: [String.t()]
  def columns(file) do
    case schema(file) do
      fields when is_list(fields) -> Enum.map(fields, &elem(&1, 0))
      _ -> []
    end
  end

  @doc """
  Reads a file, or the part of it that the options select, into a native array.

      Vortex.read("events.vortex")
      Vortex.read("events.vortex", columns: [:id, :name], where: Vortex.expr(status >= 500))

  Options:

    * `:columns` - the fields to read, as in `select/2`. All by default.
    * `:where` - keeps rows for which an expression is true, as in `filter/2`.
    * `:limit` - the most rows to return.
    * `:max_rows` and `:max_bytes` - the largest result to allow, by default 1,000,000 rows and
      64 MiB. A larger one returns `:resource_limit`. Use `stream!/2` for more.
    * `:timeout` - one budget in milliseconds for opening and reading (30,000).
    * `:session` - a `Vortex.Session`, when `source` is not open yet.
  """
  @spec read(source() | queryable(), keyword()) :: {:ok, Array.t()} | {:error, Error.t()}
  def read(source, opts \\ []) do
    {limits, opts} =
      Options.limits!(opts, columns: nil, where: nil, limit: nil, timeout: 30_000, session: nil)

    timeout = Options.uint!(opts[:timeout], :timeout, 1, 3_600_000)

    if is_struct(source) do
      source |> query(opts) |> collect_plan(limits, timeout)
    else
      deadline = Request.deadline(timeout)

      with {:ok, file} <- open(source, timeout: timeout, session: opts[:session]) do
        try do
          Request.within(deadline, :collect, fn left ->
            file |> query(opts) |> collect_plan(limits, left)
          end)
        after
          close(file)
        end
      end
    end
  end

  defp query(source, opts) do
    plan = scan(source)
    plan = if opts[:where], do: filter(plan, opts[:where]), else: plan
    plan = if opts[:columns], do: select(plan, opts[:columns]), else: plan
    if opts[:limit], do: limit(plan, opts[:limit]), else: plan
  end

  @doc "Reads a native array or raises a typed error. Accepts the options of `read/2`."
  @spec read!(source() | queryable(), keyword()) :: Array.t()
  def read!(source, opts \\ []), do: Error.unwrap!(read(source, opts))

  @doc """
  Writes a condition or computation over fields with Elixir's operators.

      require Vortex
      Vortex.expr(status >= 500 and not is_nil(name))
      Vortex.expr(name in ["ada", "bob"] or starts_with(name, "x"))
      Vortex.expr(duration_ms / 1000)

  A bare name is a field, and `request.path` a field inside a struct field. Use
  `col("odd name")` for other names. Write `^` before an Elixir variable or expression:

      minimum = 500
      Vortex.expr(status >= ^minimum and day == ^Date.utc_today())

  A pinned value may itself be an expression, so conditions can be built in parts.

  Supported are `==`, `!=`, `<`, `<=`, `>`, `>=`, `and`, `or`, `not`, `in` with a list or range,
  `+`, `-`, `*`, `/`, `div`, `rem`, `abs`, `round`, `floor`, `ceil`, `<>`, `=~`, `is_nil` and
  these functions of `Vortex.Expr`:

    * `between`, `cast`, `coalesce`, `if_else`, `lit`, `is_nan`;
    * for text: `lower`, `upper`, `trim`, `starts_with`, `ends_with`, `contains`, `like`,
      `ilike`, `strpos`, `byte_length`;
    * for dates and times: `date`, `time`, `year`, `quarter`, `month`, `day`, `weekday`, `hour`,
      `minute`, `second`, `start_of`, `time_bucket`, `convert_time_zone`, `replace_time_zone`,
      `change_time_unit`;
    * for lists: `list_length`, `list_contains`, `list_sum`.

  As in SQL, comparing a null gives null, which a filter drops: `status != 200` does not keep
  rows without a status. `x == nil` tests for null, like `is_nil(x)`. `/` always returns a
  float and `div` an integer, as in Elixir.
  """
  defmacro expr(expression), do: Vortex.Expr.Syntax.compile(expression, __CALLER__)

  @doc """
  Starts a query on an open file or a dataset. The other query functions do this themselves, so
  `Vortex.filter(file, condition)` works too.
  """
  @spec scan(queryable()) :: Scan.t()
  def scan(%Scan{} = plan), do: plan
  def scan(%File{} = file), do: %Scan{file: file}
  def scan(%Dataset{} = dataset), do: %Scan{file: dataset}

  def scan(_source) do
    raise ArgumentError,
          "expected an open file, a dataset or a scan; open a path with Vortex.open/2, " <>
            "or read it directly with Vortex.read/2"
  end

  @doc """
  Keeps rows for which an expression is true. Repeated filters combine with AND.

      Vortex.filter(file, Vortex.expr(status >= 500))

  After `select/2`, `with_columns/2` or `rename/2`, a name means the column they made, and
  otherwise a column of the file.

  A condition that is null drops its row. Floats compare in a total order: NaN equals itself and
  is above infinity, and `-0.0` is below `0.0`, so `x == 0.0` leaves out `-0.0`. Grouping puts
  the two zeros together.

  A query holds at most 1,024 parts of expressions, enough for about 250 comparisons, and 32
  levels. A list of values belongs in `x in [...]`, which counts once.
  """
  @spec filter(queryable(), Expr.t()) :: Scan.t()
  def filter(source, %Expr{} = expression) do
    plan = scan(source)
    predicate = plan.predicate
    expression = %Expr{ast: Scan.resolve(plan, expression.ast)}

    %{
      plan
      | predicate: if(predicate, do: Expr.all_of(predicate, expression), else: expression),
        prepared: nil
    }
  end

  def filter(_source, _expression) do
    raise ArgumentError,
          "expected an expression such as Vortex.expr(status >= 500); " <>
            "Elixir's own operators do not build one outside Vortex.expr/1"
  end

  @doc """
  Chooses the fields to return, in order. A field is a name, or a `{name, expression}` pair to
  rename or compute one.

      Vortex.select(file, [:id, "name", seconds: Vortex.expr(duration_ms / 1000)])

  Use `with_columns/2` to add a column and keep the others.
  """
  @spec select(queryable(), [String.t() | atom() | {String.t() | atom(), Expr.t()}]) :: Scan.t()
  def select(source, [_ | _] = fields) do
    plan = scan(source)

    projected =
      Enum.map(fields, fn
        {name, %Expr{ast: ast}} -> {Options.name!(name), Scan.resolve(plan, ast)}
        {_, _} -> raise ArgumentError, "expected field names or {name, expression} pairs"
        name -> {Options.name!(name), selected!(plan, Options.name!(name))}
      end)

    names = Enum.map(projected, &elem(&1, 0))

    if length(names) != length(Enum.uniq(names)),
      do: raise(ArgumentError, "duplicate projection name")

    %{plan | projection: projected, prepared: nil}
  end

  def select(_source, _fields),
    do: raise(ArgumentError, "expected a nonempty list of fields, such as [:id, :name]")

  defp selected!(plan, name) do
    case Scan.column(plan, name, :select) do
      {:ok, ast} -> ast
      _ -> raise ArgumentError, "#{inspect(name)} is not among the columns selected before"
    end
  end

  @doc """
  Adds computed columns to the result, or replaces those of the same name in their place.

      file
      |> Vortex.with_columns(total: Vortex.expr(price * quantity))
      |> Vortex.filter(Vortex.expr(total > 100))

  The expressions may use columns that an earlier step made, but not each other's.
  """
  @spec with_columns(
          queryable(),
          %{(String.t() | atom()) => Expr.t()} | [{String.t() | atom(), Expr.t()}]
        ) :: Scan.t()
  def with_columns(source, columns) do
    plan = scan(source)

    added =
      Enum.map(columns, fn
        {name, %Expr{ast: ast}} -> {Options.name!(name), Scan.resolve(plan, ast)}
        _ -> raise ArgumentError, "expected {name, expression} pairs"
      end)

    if added != Enum.uniq_by(added, &elem(&1, 0)),
      do: raise(ArgumentError, "duplicate column name")

    projection = Enum.reduce(added, selected(plan), &List.keystore(&2, elem(&1, 0), 0, &1))
    %{plan | projection: projection, prepared: nil}
  end

  @doc """
  Renames columns of the result, given as `[old: :new]` or a map. The others keep their name
  and place.

      Vortex.rename(file, ts: :at, "Order Id": :order_id)
  """
  @spec rename(
          queryable(),
          %{(String.t() | atom()) => String.t() | atom()}
          | [{String.t() | atom(), String.t() | atom()}]
        ) :: Scan.t()
  def rename(source, names) do
    plan = scan(source)

    case Array.renamed(selected(plan), names, :rename) do
      {:ok, projection} ->
        %{plan | projection: projection, prepared: nil}

      {:error, %Error{details: %{path: [name]}}} ->
        raise ArgumentError, "there is no column #{inspect(name)} to rename"
    end
  end

  # What the query returns, as {name, expression} pairs.
  defp selected(%Scan{projection: nil, file: file}) do
    case columns(file) do
      [] -> raise ArgumentError, "this needs a table, and the file holds a single column"
      names -> for name <- names, do: {name, {:path, [name]}}
    end
  end

  defp selected(%Scan{projection: projection}), do: projection

  @doc "Restricts a query to a number of rows from a zero-based start, before filtering."
  @spec row_range(File.t() | Scan.t(), non_neg_integer(), non_neg_integer()) :: Scan.t()
  def row_range(source, start, count) do
    plan = source |> scan() |> Scan.single_file!("row_range/3")
    if plan.range, do: raise(ArgumentError, "row range is already set")
    %{plan | range: {Options.uint!(start, :offset), Options.uint!(count, :count)}, prepared: nil}
  end

  @doc "Caps the number of returned rows."
  @spec limit(queryable(), non_neg_integer()) :: Scan.t()
  def limit(source, count) do
    plan = scan(source)
    count = Options.uint!(count, :limit)
    %{plan | limit: Kernel.min(plan.limit || count, count), prepared: nil}
  end

  @doc """
  Runs a query and returns its result as a native array. Takes the `:max_rows`, `:max_bytes`
  and `:timeout` options of `read/2`.
  """
  @spec collect(queryable(), keyword()) :: {:ok, Array.t()} | {:error, Error.t()}
  def collect(source, opts \\ []) do
    plan = scan(source)
    {limits, opts} = Options.limits!(opts, timeout: 30_000)
    timeout = Options.uint!(opts[:timeout], :timeout, 1, 3_600_000)
    collect_plan(plan, limits, timeout)
  end

  @doc "Runs a query or raises a typed error."
  @spec collect!(queryable(), keyword()) :: Array.t()
  def collect!(source, opts \\ []), do: Error.unwrap!(collect(source, opts))

  @doc """
  Streams the result of a query as native arrays, reading only as they are consumed.

  Options:

    * `:batch_size` - the most rows in one array (8,192).
    * `:max_bytes` - the largest array in bytes (64 MiB). Larger ones are split.
    * `:prefetch` - arrays to read ahead of the consumer, 0 to 16 (0).
    * `:timeout` - milliseconds that each array may take (30,000).
    * `:total_timeout` - milliseconds for the whole stream, from the first demand.

  Options are checked at once; nothing is read before the stream is enumerated.
  """
  @spec stream!(queryable(), keyword()) :: Enumerable.t()
  def stream!(source, opts \\ []) do
    plan = scan(source)
    {timeout, cursor_opts} = Keyword.pop(opts, :timeout, 30_000)
    {total, cursor_opts} = Keyword.pop(cursor_opts, :total_timeout)
    timeout = Options.uint!(timeout, :timeout, 1, 3_600_000)
    total = total && Options.uint!(total, :total_timeout, 1, 86_400_000)
    Scan.validate_cursor_options!(cursor_opts)
    Batches.stream(plan, cursor_opts, timeout, total)
  end

  @doc """
  Streams the rows of a query as maps, reading only as they are consumed.

      file
      |> Vortex.filter(Vortex.expr(status >= 500))
      |> Vortex.stream_rows!(keys: :atoms)
      |> Enum.each(&notify/1)

  Takes the options of `stream!/2`, and `:keys` and `:structs` as in `Vortex.Array.to_rows/2`.
  Working on whole arrays with `stream!/2` is much faster when Elixir does not need every value.
  """
  @spec stream_rows!(queryable(), keyword()) :: Enumerable.t()
  def stream_rows!(source, opts \\ []) do
    {rows, opts} = Keyword.split(opts, [:keys, :structs])
    # The stream limits the arrays already.
    rows = [max_rows: 1_000_000, max_bytes: @any_size] ++ rows
    source |> stream!(opts) |> Stream.flat_map(&Array.to_rows!(&1, rows))
  end

  @doc "Counts the rows of a query without reading its columns. Accepts `:timeout`."
  @spec count(queryable(), keyword()) :: {:ok, non_neg_integer()} | {:error, Error.t()}
  def count(source, opts \\ []) do
    plan = scan(source)
    timeout = Options.request!(opts)[:timeout]

    case plan.file do
      %Dataset{} -> Dataset.count(plan, timeout)
      _file -> Scan.count_rows(plan, timeout)
    end
  end

  @doc "Counts the rows of a query or raises a typed error."
  @spec count!(queryable(), keyword()) :: non_neg_integer()
  def count!(source, opts \\ []), do: Error.unwrap!(count(source, opts))

  exact_sums = """

  A sum of integers is an integer of 64 bits, and one of decimals has up to ten digits more
  than the column, 76 at most. Both are exact, and a total that does not fit gives `:overflow`.
  Sums of floats are rounded, so another order of the rows or division over files can change
  the last digits; `aggregate/3` corrects for that.
  """

  for {function, description, extra} <- [
        {:sum, "Adds up", exact_sums},
        {:min, "Finds the smallest value of", ""},
        {:max, "Finds the largest value of", ""}
      ] do
    @doc """
    #{description} one column over the rows of a query, without collecting them.

        Vortex.#{function}(file, :duration_ms)

    `column` is a name, or an expression over the file. When the query has a `select/2`, a name
    means a selected field. Nulls and NaNs are skipped, and the result is `nil` when no value is
    left. `min/3` and `max/3` of a whole column use the footer statistics when those are exact,
    and then read no data.
    #{extra}
    Options: `:timeout`, and `:structs` as in `Vortex.Array.to_list/2`.
    """
    @spec unquote(function)(queryable(), String.t() | atom() | Expr.t(), keyword()) ::
            {:ok, term()} | {:error, Error.t()}
    def unquote(function)(source, column, opts \\ []),
      do: reduce(scan(source), unquote(function), column, opts)

    @doc "#{description} one column or raises a typed error. See `#{function}/3`."
    @spec unquote(:"#{function}!")(queryable(), String.t() | atom() | Expr.t(), keyword()) ::
            term()
    def unquote(:"#{function}!")(source, column, opts \\ []),
      do: Error.unwrap!(unquote(function)(source, column, opts))
  end

  defp reduce(plan, operation, column, opts) do
    opts = Options.request!(opts, structs: true)
    deadline = Request.deadline(opts[:timeout])

    with {:ok, ast} <- Scan.column(plan, column, operation) do
      plan = %{plan | projection: ast, prepared: nil}

      case plan.file do
        %Dataset{} -> Dataset.reduce(plan, operation, opts[:timeout])
        _file -> Scan.reduce(plan, operation, opts[:timeout])
      end
      |> case do
        {:ok, {value, dtype}} -> Array.structs({:ok, value}, dtype, opts, operation)
        {:error, %Error{code: :overflow}} -> wide_sum(plan, ast, opts, deadline)
        error -> error
      end
    end
  end

  # A sum may leave the range of its type on the way to a total inside it, depending on the order
  # of the rows and on how files divide them. Aggregates add in a wider type and check the total,
  # so they settle whether it is a real overflow.
  defp wide_sum(plan, ast, opts, deadline) do
    aggregates = [total: {:sum, %Expr{ast: ast}}]
    plan = %{plan | projection: nil, prepared: nil}

    with {:ok, %{total: total}} <-
           plan
           |> group([], aggregates, {1, @any_size}, deadline, :sum)
           |> Vortex.Groups.to_map(aggregates, opts),
         do: {:ok, total}
  end

  @doc """
  Computes several aggregates of a query in one pass over its rows.

      Vortex.aggregate(file, rows: :count, average: {:mean, :ms}, slowest: {:max, :ms})
      #=> {:ok, %{rows: 4, average: 21.5, slowest: 60}}

  Each aggregate is `:count`, for the number of rows, or a function and a column:

    * `:count` and `:null_count` - the number of values that are not null, or that are;
    * `:count_distinct` - the number of different values. It holds them all in memory;
    * `:sum` and `:mean` - of numbers and booleans. A mean is a float;
    * `:median`, or `{:quantile, :ms, 0.95}` for any share from 0 to 1 - the exact value,
      interpolated between the two nearest. It holds all numbers in memory;
    * `:stddev` and `:variance` - of a sample, so `nil` for fewer than two values;
    * `:min` and `:max` - of numbers, booleans, text, bytes, times and UUIDs;
    * `:first` and `:last` - the first or last value that is not null, in file order.

  A column is a name or an expression, as in `{:sum, Vortex.expr(price * quantity)}`. Nulls are
  skipped, as are NaNs by sums, means, quantiles and extremes, and the result is `nil` when no
  value is left. The keys of the result are the names as given.

  A last element `where: condition` counts only some rows for that aggregate:

      Vortex.aggregate(file,
        requests: :count,
        errors: {:count, where: Vortex.expr(status >= 500)},
        slow: {:quantile, :ms, 0.99, where: Vortex.expr(method == "GET")}
      )

  Counts, extremes, and sums of integers and decimals are exact. Sums and means of floats are
  corrected for rounding, so that the order of the rows and their division over files hardly
  change them. Variances may differ in the last few digits.

  Takes `:timeout` and `:structs`, as `sum/3` does, and `:max_bytes`, the most memory that
  distinct values and quantiles may take (256 MiB). See the operations guide for what it counts.
  """
  @spec aggregate(queryable(), aggregates(), keyword()) :: {:ok, map()} | {:error, Error.t()}
  def aggregate(source, aggregates, opts \\ []) do
    plan = scan(source)
    opts = Options.request!(opts, structs: true, max_bytes: 256 * 1024 * 1024)
    limits = {1, Options.uint!(opts[:max_bytes], :max_bytes)}

    deadline = Request.deadline(opts[:timeout])

    result =
      with {filtered, plain} <- Vortex.Groups.filtered(plan, aggregates),
           {:error, %Error{code: code}} when code in [:invalid_expression, :type_mismatch] <-
             group(filtered, [], plain, limits, deadline, :aggregate) do
        # As a condition of the aggregates, it gives the error that names one of them.
        nil
      end

    (result || group(plan, [], aggregates, limits, deadline, :aggregate))
    |> Vortex.Groups.to_map(aggregates, opts)
  end

  @doc "Computes several aggregates or raises a typed error. See `aggregate/3`."
  @spec aggregate!(queryable(), aggregates(), keyword()) :: map()
  def aggregate!(source, aggregates, opts \\ []),
    do: Error.unwrap!(aggregate(source, aggregates, opts))

  @doc """
  Groups the rows of a query by one or more keys and computes aggregates for each group.

      Vortex.group_by(file, :region, orders: :count, total: {:sum, :amount})
      Vortex.group_by(file, [:region, day: Vortex.expr(date(at))], orders: :count)

  A key is a name, or a `{name, expression}` pair to compute one. Aggregates are those of
  `aggregate/3`. Without any, the result holds the distinct keys.

  The result is a table with the keys first, one row per group, in the order in which the
  groups first appear. Rows with a null key form a group of their own.

      Vortex.group_by(file, :customer, [total: {:sum, :amount}], order_by: [desc: :total], limit: 10)

  `:order_by` orders the groups by columns of the result, as `Vortex.Array.sort/2` does, and
  `:limit` keeps the first ones.

  Only the groups are held in memory, not the rows. `:max_rows` limits their number (1,000,000)
  and `:max_bytes` their estimated size (64 MiB). Also takes `:timeout`.
  """
  @spec group_by(queryable(), key() | [key()], aggregates(), keyword()) ::
          {:ok, Array.t()} | {:error, Error.t()}
  def group_by(source, keys, aggregates \\ [], opts \\ []) do
    plan = scan(source)
    {limits, opts} = Options.limits!(opts, timeout: 30_000, order_by: nil, limit: nil)
    timeout = Options.uint!(opts[:timeout], :timeout, 1, 3_600_000)
    limit = opts[:limit] && Options.uint!(opts[:limit], :limit)
    if keys == [], do: raise(ArgumentError, "expected a key; use aggregate/3 for all rows")
    deadline = Request.deadline(timeout)

    plan
    |> group(keys, aggregates, limits, deadline, :group_by, opts[:order_by])
    |> Vortex.Groups.arrange(opts[:order_by], limit, deadline)
  end

  @doc "Groups rows or raises a typed error. See `group_by/4`."
  @spec group_by!(queryable(), key() | [key()], aggregates(), keyword()) :: Array.t()
  def group_by!(source, keys, aggregates \\ [], opts \\ []),
    do: Error.unwrap!(group_by(source, keys, aggregates, opts))

  defp group(plan, keys, aggregates, limits, deadline, operation, order_by \\ nil) do
    with {:ok, groups} <-
           Vortex.Groups.new(keys, aggregates, plan, limits, operation),
         :ok <- Vortex.Groups.check_order(groups, order_by, operation),
         plan = %{plan | projection: groups.fields, prepared: nil},
         {:ok, part} <-
           Request.within(deadline, operation, fn left ->
             case plan.file do
               %Dataset{} -> Dataset.group(plan, groups, operation, left)
               _file -> Scan.group(plan, groups, operation, left)
             end
           end),
         do:
           Request.within(
             deadline,
             operation,
             &Vortex.Groups.finish(part, groups, operation, &1)
           )
  end

  @doc """
  Returns the first rows of a query in the order of some keys, best first.

      Vortex.top(file, 10, desc: :amount)
      file |> Vortex.filter(Vortex.expr(status >= 500)) |> Vortex.top(100, [:host, desc: :at])

  The keys are those of `Vortex.Array.sort/2`: ascending unless written as `desc: key`, with
  nulls last. They may be columns that the query does not select. Equal rows keep their order.

  Only the best `count` rows are held in memory, however many files a dataset has. Blocks and
  files are left out if their statistics show that none of their rows is among the best. That
  makes the latest rows of a file in order of time fast to find. Within a
  remote file, blocks are only left out from about four million rows, since finding out which
  ones takes more requests one after the other.

  Takes `:max_bytes`, the most memory that the result and its keys may take (64 MiB), and
  `:timeout`, which covers all files and putting their rows in order.
  """
  @spec top(queryable(), pos_integer(), Array.sort_key() | [Array.sort_key()], keyword()) ::
          {:ok, Array.t()} | {:error, Error.t()}
  def top(source, count, keys, opts \\ []) do
    plan = scan(source)
    count = Options.uint!(count, :count, 1, 1_000_000)
    opts = Options.request!(opts, max_bytes: 64 * 1024 * 1024)
    max_bytes = Options.uint!(opts[:max_bytes], :max_bytes)

    if plan.limit,
      do: raise(ArgumentError, "the query has a limit already; give top/4 the number of rows")

    rows = if plan.projection, do: {:pack, plan.projection}, else: :expr_root

    {fields, descending} = Array.sort_fields(plan, keys)
    plan = %{plan | projection: [{"keys", {:pack, fields}}, {"rows", rows}], prepared: nil}
    deadline = Request.deadline(opts[:timeout])

    with {:ok, best} <-
           (case plan.file do
              %Dataset{} -> Dataset.top(plan, count, descending, max_bytes, opts[:timeout])
              _file -> Scan.top(plan, count, descending, max_bytes, opts[:timeout])
            end) do
      Request.within(deadline, :top, fn left ->
        best |> Native.top_finish(left) |> Array.from_native(:top)
      end)
    end
    |> Error.limited({count, max_bytes}, 0, "raise the limit or select less")
    |> Array.explain_order()
  end

  @doc "Returns the first rows in order or raises a typed error. See `top/4`."
  @spec top!(queryable(), pos_integer(), Array.sort_key() | [Array.sort_key()], keyword()) ::
          Array.t()
  def top!(source, count, keys, opts \\ []),
    do: Error.unwrap!(top(source, count, keys, opts))

  @doc """
  Describes what a query will read and return, without running it: the filter, the fields it
  needs and the schema of the result.
  """
  @spec explain(queryable()) :: {:ok, map()} | {:error, Error.t()}
  def explain(source), do: source |> scan() |> Scan.explain()

  @doc """
  Checks and compiles a query on one file once, for running it many times.

  The result is used like any other query. Changing it, for example with `filter/2`, compiles it
  again. Compiling takes microseconds, so this pays off only for very small, frequent reads.
  """
  @spec prepare(File.t() | Scan.t()) :: {:ok, Scan.t()} | {:error, Error.t()}
  def prepare(source), do: source |> scan() |> Scan.prepare()

  @doc "Compiles a query for reuse or raises a typed error."
  @spec prepare!(File.t() | Scan.t()) :: Scan.t()
  def prepare!(source), do: Error.unwrap!(prepare(source))

  @doc """
  Takes zero-based positions from a file, preserving requested order and duplicates.

  Positions are a list, a range such as `0..99//10`, or a binary of unsigned 64-bit
  little-endian integers.

  Only the sorted unique positions are read upstream. `:max_rows` bounds the number of
  requested positions. `:max_bytes` bounds index working memory, the estimated physical
  size of the gathered unique rows and the logical decoded size after multiplicity is
  restored, so `take(file, List.duplicate(i, n))` counts row `i` `n` times. Exceeding any
  bound returns `resource_limit` without a partial value.
  """
  @spec take(File.t(), [non_neg_integer()] | Range.t() | binary(), keyword()) ::
          {:ok, Array.t()} | {:error, Error.t()}
  def take(%File{} = file, indices, opts \\ [])
      when is_list(indices) or is_binary(indices) or is_struct(indices, Range) do
    {limits, opts} = Options.limits!(opts, timeout: 30_000)
    timeout = Options.uint!(opts[:timeout], :timeout, 1, 3_600_000)

    Telemetry.span(:take, file.source, fn ->
      Telemetry.with_storage(file.storage, :take, fn ->
        case Array.encode_positions(indices) do
          {:ok, encoded} ->
            do_take(file, encoded, limits, timeout)
            |> Array.from_native(:take)
            |> limited_take(limits, indices)

          {:error, _} = error ->
            error
        end
      end)
    end)
  end

  defp do_take(%File{session: nil} = file, encoded, limits, timeout) do
    Request.call(
      :take,
      timeout,
      &Native.file_take(file.reference, encoded, limits, &1, &2),
      :timeout,
      nil
    )
  end

  defp do_take(%File{} = file, encoded, limits, timeout) do
    with {:ok, prepared} <-
           Native.selection_prepare(file.reference, encoded, limits)
           |> Error.translate(:take) do
      Request.call(
        :take,
        timeout,
        &Native.file_take_prepared(file.reference, prepared, limits, &1, &2),
        :timeout,
        file.session
      )
    end
  end

  # A take accepts at most a million positions, whatever `:max_rows` says.
  defp limited_take({:error, %Error{code: :resource_limit}} = error, {rows, bytes}, indices),
    do: Error.limited(error, {Kernel.min(rows, 1_000_000), bytes}, index_count(indices))

  defp limited_take(result, _limits, _indices), do: result

  defp index_count(indices) when is_list(indices), do: length(indices)
  defp index_count(indices) when is_binary(indices), do: div(byte_size(indices), 8)
  defp index_count(%Range{} = range), do: Range.size(range)

  @doc "Takes positions or raises a typed error. See `take/3`."
  @spec take!(File.t(), [non_neg_integer()] | Range.t() | binary(), keyword()) :: Array.t()
  def take!(file, indices, opts \\ []), do: Error.unwrap!(take(file, indices, opts))

  @doc "Reads a clamped, contiguous slice using a zero-based offset."
  @spec slice(File.t(), non_neg_integer(), non_neg_integer(), keyword()) ::
          {:ok, Array.t()} | {:error, Error.t()}
  def slice(%File{} = file, offset, count, opts \\ []) do
    file |> scan() |> row_range(offset, count) |> collect(opts)
  end

  @doc "Reads a slice or raises a typed error. See `slice/4`."
  @spec slice!(File.t(), non_neg_integer(), non_neg_integer(), keyword()) :: Array.t()
  def slice!(file, offset, count, opts \\ []),
    do: Error.unwrap!(slice(file, offset, count, opts))

  @doc """
  Writes a table to a local path or to `Vortex.Storage.object/2`.

      Vortex.write("a.vortex", id: 1..3, name: ["ada", nil, "bob"])
      Vortex.write("b.vortex", [%{id: 1, name: "ada"}, %{id: 2, name: "bob"}])
      Vortex.write("c.vortex", Vortex.filter(file, Vortex.expr(status >= 500)))
      Vortex.write("d.vortex", Stream.map(orders, &Map.take(&1, [:id, :total])))
      Vortex.write("events", rows, partition_by: :day)

  `data` is one of:

    * a `Vortex.Array`;
    * columns, as a map or `{name, values}` pairs, see `Vortex.Array.from_columns/2`;
    * rows, as a list of maps, see `Vortex.Array.from_rows/2`. With `missing: nil`, a row may
      leave out keys;
    * an open file, a dataset or a query, which is streamed;
    * a stream of rows, which is written 10,000 rows at a time. Without a `:schema`, the first
      10,000 decide the types, and every column may hold nulls;
    * a list or stream of batches, each an array, columns or a list of rows. Only one batch is
      held at a time. Without a `:schema`, the first batch decides the types. A map whose
      values are all lists is a batch of columns, not a row, unless a row came before it.

  An existing file is an error unless `overwrite: true` is given. A file appears complete or not
  at all.

  ## Many files

  With `partition_by: :day`, the destination is a folder, or a key prefix, and each distinct
  value gets a file of its own, such as `events/day=2026-12-21/part-0.vortex`. A list of columns
  gives nested folders. The columns are kept in the folder names, not in the files;
  `Vortex.Dataset.open/2` turns them back into columns and skips folders that a filter excludes.

    * `:partition_by` - columns of integers, text, dates or booleans.
    * `:file_name` - the name of the file in each folder (`"part-0.vortex"`). Choose another one
      to add to an existing dataset.
    * `:max_partitions` - the most files to write (256). They are all open at the same time.

  No file appears before all data is written. Then they appear a few at a time, so a reader may
  briefly see only some of them. When one fails:

    * on disk, the new files of this call are removed again. Files that `overwrite: true` has
      replaced cannot be brought back, and stay;
    * in a storage client, the objects already written stay, because writing never deletes objects;
    * `details.remaining` of the error lists the files of this call that stayed, if any.

  A crash of the VM at that moment can also leave some of the files. For a dataset that must never
  be seen half written, write to a new folder and switch readers to it afterwards.

  ## Options

  `:schema`, `:missing`, `:overwrite`, `:compression`, `:metadata` and the others of `Vortex.Writer.open/3`,
  or of `Vortex.Storage.write/4` for an object, and `:timeout`. With `:partition_by`, files that are
  finished or sent at the same time each get `:timeout` times their number, at most 8, because
  they slow each other down. Use `Vortex.Writer.write_stream/3`
  to get the size of the written file.
  """
  @spec write(
          Path.t() | {:object, Storage.t(), String.t()},
          table() | queryable() | Enumerable.t(),
          keyword()
        ) :: :ok | {:error, Error.t()}
  def write(destination, data, opts \\ []) do
    {partition, opts} = Keyword.split(opts, [:partition_by, :file_name, :max_partitions])

    {backend, publish} =
      case destination do
        _ when partition != [] ->
          {Vortex.Partitions.backend(destination),
           &Vortex.Partitions.write(destination, &1, partition, &2)}

        {:object, %Storage{} = client, key} ->
          {client.backend, &publish_object(client, key, &1, &2)}

        path ->
          {:local, &publish_file(path, &1, &2)}
      end

    schema = opts[:schema]
    {missing, opts} = Keyword.pop(opts, :missing, :error)

    result =
      Telemetry.span(:write, backend, fn ->
        try do
          with {:ok, input} <- Vortex.Input.prepare(data, schema, missing),
               do: publish.(input, opts)
        rescue
          # Reading a query or converting a batch raises inside the stream.
          error in Error -> {:error, error}
        end
      end)

    with {:ok, _summary} <- result, do: :ok
  end

  defp publish_file(path, {:array, array}, opts),
    do:
      Vortex.Writer.write_stream(
        path,
        [array],
        Keyword.put_new(opts, :max_batch_bytes, @any_size)
      )

  defp publish_file(path, {:batches, batches, schema}, opts) do
    opts = opts |> Keyword.put(:schema, schema) |> Keyword.put_new(:max_batch_bytes, @any_size)
    Vortex.Writer.write_stream(path, batches, opts)
  end

  defp publish_object(client, key, {:array, array}, opts),
    do: Storage.write(client, key, array, Keyword.delete(opts, :schema))

  defp publish_object(client, key, {:batches, batches, schema}, opts) do
    opts = opts |> Keyword.put(:schema, schema) |> Keyword.put_new(:max_batch_bytes, @any_size)
    Storage.write_stream(client, key, batches, opts)
  end

  @doc "Writes a table or raises a typed error. See `write/3`."
  @spec write!(
          Path.t() | {:object, Storage.t(), String.t()},
          table() | queryable() | Enumerable.t(),
          keyword()
        ) :: :ok
  def write!(destination, data, opts \\ []),
    do: Error.unwrap!(write(destination, data, opts))

  @doc "Returns the checked-in capability matrix for the compiled library."
  @spec capabilities() :: map()
  def capabilities do
    :vortex
    |> Application.app_dir("priv/capabilities.json")
    |> Elixir.File.read!()
    |> Jason.decode!()
  end

  @doc "Returns the Elixir package version."
  @spec version() :: String.t()
  def version, do: Application.spec(:vortex, :vsn) |> to_string()

  defp session_options(nil, opts), do: {:ok, opts}
  defp session_options(%Session{} = session, opts), do: Session.options(session, opts)
  defp session_options(_invalid, _), do: raise(ArgumentError, "expected a Vortex.Session")

  defp open_with(kind, timeout, session, storage, submit) do
    Telemetry.span(:open, kind, fn ->
      Telemetry.with_storage(storage, :open, fn ->
        with :ok <- Session.check(session),
             {:ok, reference} <- Request.call(:open, timeout, submit, :timeout, session) do
          {:ok, File.new(reference, kind, session, storage)}
        end
      end)
    end)
  end

  defp collect_plan(%Scan{file: %Dataset{}} = plan, limits, timeout),
    do: Dataset.collect(plan, limits, timeout)

  defp collect_plan(plan, limits, timeout), do: Scan.collect(plan, limits, timeout)
end
