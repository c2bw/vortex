defmodule Vortex.Scan do
  @moduledoc """
  An immutable query plan, built and run with the functions of `Vortex`.

  Execution applies the row range, the combined filters, the projection and the limit, in that
  order, whatever the order of the calls. Filters keep only rows where the predicate is true.

  This module holds what most programs do not need: checking a plan without running it, and
  pull cursors.
  """

  alias Vortex.{Array, Cursor, Dataset, DType, Error, Expr, File, Native, Options, Request}

  @enforce_keys [:file]
  defstruct [:file, :predicate, :projection, :range, :limit, :prepared]

  @opaque t :: %__MODULE__{
            file: File.t() | Dataset.t(),
            predicate: Expr.t() | nil,
            projection: [{String.t(), term()}] | nil,
            range: {non_neg_integer(), non_neg_integer()} | nil,
            limit: non_neg_integer() | nil,
            prepared: reference() | nil
          }

  @doc "Validates a plan and returns its output dtype or ordered table schema."
  @spec validate(t()) :: {:ok, DType.fields() | DType.t()} | {:error, Error.t()}
  def validate(%__MODULE__{} = plan) do
    with {:ok, compiled} <- compile(plan) do
      {:ok, DType.fields(Native.scan_dtype(compiled))}
    end
  end

  @doc false
  def explain(%__MODULE__{} = plan) do
    with {:ok, schema} <- validate(plan) do
      {:ok,
       %{
         source: source(plan),
         row_range: plan.range,
         filter: if(plan.predicate, do: :native, else: :none),
         required_fields: required_fields(plan),
         limit: plan.limit,
         output_schema: schema,
         observed_pruning: :not_executed,
         bytes_fetched: :not_executed
       }}
    end
  end

  @doc false
  def source(%__MODULE__{file: %Dataset{}}), do: :dataset
  def source(%__MODULE__{file: file}), do: file.source

  @doc false
  def collect(%__MODULE__{file: file} = plan, limits, timeout) do
    Vortex.Telemetry.span(:scan, file.source, fn ->
      Vortex.Telemetry.with_storage(file.storage, :scan, fn ->
        with {:ok, compiled} <- compile(plan) do
          Request.call(
            :collect,
            timeout,
            &Native.scan_collect(compiled, limits, &1, &2),
            :timeout,
            file.session
          )
          |> Array.from_native(:collect)
          |> Error.limited(
            limits,
            known_rows(plan, limits),
            "raise the limit, select less or use Vortex.stream!/2"
          )
        end
      end)
    end)
  end

  # The size of the result, or nil when a filter leaves it unknown.
  defp known_rows(%{file: file, range: range, limit: limit} = plan, {max_rows, _}) do
    rows =
      case range do
        nil -> file.row_count
        {start, count} -> min(count, max(file.row_count - start, 0))
      end

    rows = min(rows, limit || rows)
    if plan.predicate && rows > max_rows, do: nil, else: rows
  end

  @doc false
  def count_rows(
        %__MODULE__{
          file: %File{session: nil} = file,
          predicate: nil,
          projection: projection,
          prepared: prepared
        } = plan,
        _timeout
      )
      when is_nil(projection) or not is_nil(prepared) do
    Native.file_count_unfiltered(file.reference, plan.range, plan.limit)
    |> Error.translate(:count)
  end

  def count_rows(%__MODULE__{file: file} = plan, timeout) do
    Vortex.Telemetry.with_storage(file.storage, :count, fn ->
      with {:ok, compiled} <- compile(plan) do
        submit = &Native.scan_count(compiled, &1, &2)
        Request.call(:count, timeout, submit, :timeout, file.session)
      end
    end)
  end

  @doc false
  # Aggregates a plan whose projection is one expression. Returns the stored value with the
  # dtype it was read as.
  def reduce(%__MODULE__{file: file} = plan, operation, timeout) do
    Vortex.Telemetry.with_storage(file.storage, operation, fn ->
      with {:ok, compiled} <- compile(plan),
           submit = &Native.scan_reduce(compiled, operation, &1, &2),
           {:ok, value} <- Request.call(operation, timeout, submit, :timeout, file.session) do
        {:ok, {value, Native.scan_dtype(compiled)}}
      end
    end)
  end

  @doc false
  # Returns the groups that one file holds, for a plan that selects the fields of `groups`.
  def group(%__MODULE__{file: file} = plan, groups, operation, timeout) do
    Vortex.Telemetry.with_storage(file.storage, operation, fn ->
      with {:ok, compiled} <- compile(plan) do
        %{keys: keys, aggregates: aggregates, limits: limits} = groups
        submit = &Native.scan_group(compiled, keys, aggregates, limits, &1, &2)

        Request.call(operation, timeout, submit, :timeout, file.session)
        |> Vortex.Groups.explain(groups)
      end
    end)
  end

  @doc false
  # Finds the first `count` rows, for a plan that selects their keys and the rows. The result is
  # for `Vortex.Native.top_merge/3` and `top_finish/2`. The files of a dataset share a bound from
  # `Vortex.Native.top_shared/1`, so that one can leave out what others have beaten.
  def top(%__MODULE__{file: file} = plan, count, descending, max_bytes, shared \\ nil, timeout) do
    Vortex.Telemetry.span(:scan, file.source, fn ->
      Vortex.Telemetry.with_storage(file.storage, :top, fn ->
        with {:ok, compiled} <- compile(plan) do
          submit = &Native.scan_top(compiled, {count, max_bytes}, descending, shared, &1, &2)

          Request.call(:top, timeout, submit, :timeout, file.session)
        end
      end)
    end)
  end

  @doc false
  # The expression behind a column that a call names: a selected one when the query selects
  # columns, or else one of the file. Expressions may name either.
  def column(nil, %Expr{ast: ast}, _operation), do: {:ok, ast}
  def column(nil, name, _operation), do: {:ok, Expr.col(name).ast}
  def column(plan, %Expr{ast: ast}, _operation), do: {:ok, resolve(plan, ast)}
  def column(%{projection: nil}, name, _operation), do: {:ok, Expr.col(name).ast}

  def column(%{projection: projection}, name, operation) do
    name = Options.name!(name)

    with nil <- List.keyfind(projection, name, 0) do
      {:error, Error.new(:invalid_expression, operation, %{reason: :unknown_field, path: [name]})}
    else
      {_, ast} -> {:ok, ast}
    end
  end

  @doc false
  # Replaces the names of selected columns by what they stand for. Other names are columns of
  # the file.
  def resolve(%{projection: nil}, ast), do: ast

  def resolve(%{projection: projection}, ast) do
    selected = Map.new(projection)

    column = fn [name | rest] = path ->
      case selected do
        %{^name => ast} -> inside(ast, rest) || {:path, path}
        _ -> {:path, path}
      end
    end

    Expr.rewrite(ast, column, :expr_root)
  end

  defp inside(ast, []), do: ast
  defp inside({:path, path}, rest), do: {:path, path ++ rest}

  defp inside({:pack, fields}, [name | rest]) do
    with {_, ast} <- List.keyfind(fields, name, 0), do: inside(ast, rest)
  end

  defp inside(_ast, _rest), do: nil

  @doc false
  def prepare(%__MODULE__{} = plan) do
    single_file!(plan, "prepare/1")

    with {:ok, compiled} <- compile(%{plan | prepared: nil}),
         do: {:ok, %{plan | prepared: compiled}}
  end

  @doc false
  def single_file!(%__MODULE__{file: %Dataset{}}, function),
    do: raise(ArgumentError, "#{function} works on a single file, not on a dataset")

  def single_file!(%__MODULE__{} = plan, _function), do: plan

  @doc "Opens a pull cursor owned by the calling process."
  @spec cursor(t(), keyword()) :: {:ok, Cursor.t()} | {:error, Error.t()}
  def cursor(%__MODULE__{} = plan, opts \\ []) do
    {size, max_bytes, prefetch} = validate_cursor_options!(opts)
    single_file!(plan, "cursor/2")

    with {:ok, compiled} <- compile(plan),
         {:ok, reference} <-
           Error.translate(Native.cursor_open(compiled, size, max_bytes, prefetch), :cursor) do
      {:ok, Cursor.new(reference, plan.file.session)}
    end
  end

  @doc false
  def validate_cursor_options!(opts) do
    opts = Options.validate!(opts, batch_size: 8192, max_bytes: 64 * 1024 * 1024, prefetch: 0)

    {Options.uint!(opts[:batch_size], :batch_size, 1, 1_000_000),
     Options.uint!(opts[:max_bytes], :max_bytes, 1),
     Options.uint!(opts[:prefetch], :prefetch, 0, 16)}
  end

  @doc false
  # The timeout is for opening a file of a dataset; nothing else here waits.
  def compile(plan, timeout \\ 30_000)

  def compile(%__MODULE__{prepared: compiled}, _timeout) when is_reference(compiled),
    do: {:ok, compiled}

  # The files of a dataset share one schema, so the first one answers for all.
  def compile(%__MODULE__{file: %Dataset{}} = plan, timeout) do
    {[first | _], plan} = Dataset.prune(plan)

    with {:ok, plan} <- Dataset.open_file(plan, first, timeout) do
      result = compile(plan)
      Vortex.close(plan.file)
      result
    end
  end

  def compile(%__MODULE__{} = plan, _timeout) do
    predicate = if plan.predicate, do: plan.predicate.ast

    Error.translate(
      Native.scan_compile(
        plan.file.reference,
        predicate,
        plan.projection,
        plan.range,
        plan.limit
      ),
      :scan
    )
    |> case do
      {:error, %Error{code: :resource_limit, details: details}} = error when details == %{} ->
        hint = "expressions may have 1,024 parts and 32 levels; compare with many values with in"
        Error.with_hint(error, hint)

      result ->
        result
    end
  end

  defp required_fields(%{projection: nil}), do: :all

  defp required_fields(plan) do
    nodes = Enum.map(plan.projection, &elem(&1, 1))
    nodes = if plan.predicate, do: [plan.predicate.ast | nodes], else: nodes

    with paths when is_list(paths) <- nodes |> List.to_tuple() |> paths(),
         do: paths |> Enum.uniq() |> Enum.sort()
  end

  @doc false
  # The fields that an expression reads, or `:all` when it may read any.
  def paths(ast), do: if(root_reference?(ast), do: :all, else: named_paths(ast))

  defp root_reference?(:expr_root), do: true
  defp root_reference?({:upstream, _}), do: true
  defp root_reference?({:literal, _, _}), do: false
  defp root_reference?({:pack, fields}), do: Enum.any?(fields, &root_reference?(elem(&1, 1)))

  defp root_reference?({:call, _, _, args}), do: Enum.any?(args, &root_reference?/1)

  defp root_reference?(tuple) when is_tuple(tuple),
    do: tuple |> Tuple.to_list() |> Enum.any?(&root_reference?/1)

  defp root_reference?(_), do: false

  defp named_paths({:path, names}), do: [names]
  defp named_paths({:literal, _, _}), do: []
  defp named_paths({:pack, fields}), do: Enum.flat_map(fields, &named_paths(elem(&1, 1)))

  defp named_paths({:call, _, _, args}), do: Enum.flat_map(args, &named_paths/1)

  defp named_paths(tuple) when is_tuple(tuple),
    do: tuple |> Tuple.to_list() |> Enum.flat_map(&named_paths/1)

  defp named_paths(_), do: []
end

defimpl Inspect, for: Vortex.Scan do
  import Inspect.Algebra

  def inspect(plan, opts) do
    steps =
      for {name, value, doc} <- [
            {"filter", plan.predicate, &Vortex.Expr.to_doc(&1.ast, opts)},
            {"select", plan.projection, &Vortex.Expr.fields_doc(&1, opts, true)},
            {"row_range", plan.range, &to_doc(&1, opts)},
            {"limit", plan.limit, &to_doc(&1, opts)}
          ],
          value != nil,
          do: concat([", ", name, ": ", doc.(value)])

    concat(["#Vortex.Scan<", Atom.to_string(Vortex.Scan.source(plan))] ++ steps ++ [">"])
  end
end
