defmodule Vortex.Groups do
  @moduledoc false
  # What `group_by` and `aggregate` ask the native engine to compute: one projection with the
  # keys first and then the columns that the aggregates read, each only once.

  alias Vortex.{Array, Error, Expr, Native, Options, Request, Scan}

  @operations [:count, :null_count, :count_distinct, :sum, :mean, :median, :stddev, :variance] ++
                [:min, :max, :first, :last]

  # `described` says what each aggregate computes, for errors.
  @enforce_keys [:names, :keys, :fields, :aggregates, :described, :limits]
  defstruct @enforce_keys

  @doc "Reads the arguments; names refer to what `plan` selects."
  def new(keys, aggregates, plan, limits, operation) do
    keys = Enum.map(List.wrap(keys), &key!/1)
    aggregates = aggregates!(aggregates)
    names = Enum.map(keys, &elem(&1, 0)) ++ Enum.map(aggregates, &elem(&1, 0))

    if names == [], do: raise(ArgumentError, "expected at least one aggregate")
    if Enum.uniq(names) != names, do: raise(ArgumentError, "duplicate name in the result")

    with {:ok, keys} <- columns(Enum.map(keys, &elem(&1, 1)), plan, operation),
         # Each aggregate reads a column, a condition, both or neither.
         read = for({_, {_, column, where, _}} <- aggregates, do: [column, where]),
         read = read |> List.flatten() |> Enum.reject(&is_nil/1),
         {:ok, read} <- columns(read, plan, operation) do
      inputs = Enum.uniq(read)
      count = length(keys)

      place = fn
        nil, read -> {nil, read}
        _, [ast | read] -> {count + Enum.find_index(inputs, &(&1 == ast)), read}
      end

      {specs, []} =
        Enum.map_reduce(aggregates, read, fn {_, {operation, column, where, share}}, read ->
          {column, read} = place.(column, read)
          {where, read} = place.(where, read)
          {{operation, column, where, share}, read}
        end)

      # Counting rows reads no column, but a projection needs one.
      asts = if keys ++ inputs == [], do: [Expr.lit(true, :bool).ast], else: keys ++ inputs
      fields = Enum.with_index(asts, fn ast, index -> {Integer.to_string(index), ast} end)

      {:ok,
       %__MODULE__{
         names: names,
         keys: count,
         fields: fields,
         aggregates: specs,
         described: for({_, {operation, column, _, _}} <- aggregates, do: {operation, column}),
         limits: limits
       }}
    end
  end

  defp columns(columns, plan, operation) do
    Enum.reduce_while(columns, {:ok, []}, fn column, {:ok, asts} ->
      case Scan.column(plan, column, operation) do
        {:ok, ast} -> {:cont, {:ok, [ast | asts]}}
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, asts} -> {:ok, Enum.reverse(asts)}
      error -> error
    end
  end

  defp key!({name, %Expr{} = expression}), do: {Options.name!(name), expression}

  defp key!(%Expr{}),
    do: raise(ArgumentError, "name a computed key, as in [day: Vortex.expr(date(at))]")

  defp key!(name), do: {Options.name!(name), name}

  defp aggregates!(aggregates) when is_list(aggregates) or is_map(aggregates),
    do: Enum.map(aggregates, &aggregate!/1)

  defp aggregates!(_aggregates), do: invalid!()

  defp aggregate!({name, spec}) do
    {spec, where} = condition(spec)

    {operation, column, share} =
      case spec do
        :count ->
          {:count, nil, nil}

        {:median, column} ->
          {:quantile, column, 0.5}

        {:quantile, column, share} when is_number(share) and share >= 0 and share <= 1 ->
          {:quantile, column, share * 1.0}

        {operation, column} when operation in @operations ->
          {operation, column, nil}

        _ ->
          invalid!()
      end

    column = if is_nil(column) or is_struct(column, Expr), do: column, else: Options.name!(column)
    {Options.name!(name), {operation, column, where, share}}
  end

  defp aggregate!(_aggregate), do: invalid!()

  @doc """
  The plan and the aggregates without a condition that all of them share, which the plan then has
  as a filter. That skips the parts of a file, or whole files, in which no row can match. Returns
  `nil` if there is none, or if the plan has a limit, which counts rows without the condition.
  """
  def filtered(%Scan{limit: nil} = plan, aggregates)
      when is_list(aggregates) or is_map(aggregates) do
    split =
      for {name, spec} <- aggregates, {spec, where} = condition(spec), do: {{name, spec}, where}

    with [{_, %Expr{ast: ast} = where} | _] <- split,
         true <- length(split) == Enum.count(aggregates),
         true <- Enum.all?(split, &match?({_, %Expr{ast: ^ast}}, &1)),
         do: {Vortex.filter(plan, where), Enum.map(split, &elem(&1, 0))},
         else: (_ -> nil)
  end

  def filtered(_plan, _aggregates), do: nil

  # Splits off `where: condition`, the last element of a tuple.
  defp condition({:count, [where: %Expr{} = where]}), do: {:count, where}

  defp condition({operation, column, [where: %Expr{} = where]}),
    do: {{operation, column}, where}

  defp condition({:quantile, column, share, [where: %Expr{} = where]}),
    do: {{:quantile, column, share}, where}

  defp condition(spec), do: {spec, nil}

  defp invalid! do
    raise ArgumentError,
          "expected aggregates such as [rows: :count, total: {:sum, :amount}, " <>
            "p95: {:quantile, :ms, 0.95}, errors: {:count, where: Vortex.expr(status >= 500)}]; " <>
            "the functions are :quantile, " <> Enum.map_join(@operations, ", ", &inspect/1)
  end

  @doc "Aggregates an array."
  def of_array(%Array{} = array, %__MODULE__{} = groups, operation) do
    with {:ok, input} <- Array.evaluate(array, %Expr{ast: {:pack, groups.fields}}),
         {:ok, part} <-
           Native.array_group(input.reference, groups.keys, groups.aggregates, groups.limits)
           |> Error.translate(operation)
           |> explain(groups),
         do: finish(part, groups, operation, nil)
  end

  @doc "Adds the groups of a later part to an earlier one, in `left` milliseconds."
  def merge(nil, part, _groups, _operation, _left), do: {:ok, part}

  def merge(into, part, groups, operation, left) do
    with {:ok, :ok} <-
           Native.groups_merge(into, part, left) |> Error.translate(operation) |> explain(groups),
         do: {:ok, into}
  end

  @doc "Builds the table of groups, in `left` milliseconds or without a limit."
  def finish(part, groups, operation, left) do
    Native.groups_finish(part, groups.names, left)
    |> Array.from_native(operation)
    |> explain(groups)
  end

  @doc "Adds to an error which part of the request it is about, and what a caller can do."
  def explain({:error, %Error{details: %{key: index}} = error}, groups) do
    details = %{
      field: Enum.at(groups.names, index),
      reason: "lists and structs cannot be keys",
      hint: "group by numbers, booleans, text, times or UUIDs"
    }

    {:error, Error.new(error.code, error.operation, details, error.source)}
  end

  def explain({:error, %Error{details: %{aggregate: index}} = error}, groups) do
    {operation, column} = Enum.at(groups.described, index)
    of = if is_binary(column), do: inspect(column), else: "the expression"

    reason =
      cond do
        error.code == :type_mismatch -> "the condition after where: is not a boolean"
        operation in [:min, :max] -> "#{of} has no order, as lists and structs do not"
        operation == :count_distinct -> "#{of} holds lists or structs"
        operation == :quantile -> "medians and quantiles need numbers, and #{of} has another type"
        true -> "#{operation} needs numbers, and #{of} has another type"
      end

    details = %{field: Enum.at(groups.names, groups.keys + index), reason: reason}
    {:error, Error.new(error.code, error.operation, details, error.source)}
  end

  def explain(result, groups),
    do: Error.limited(result, groups.limits, nil, "raise the limit or group by fewer values")

  @doc "Checks the names in `:order_by` before any work is done."
  def check_order(_groups, nil, _operation), do: :ok

  def check_order(%__MODULE__{names: names}, order_by, operation) do
    order_by
    |> List.wrap()
    |> Enum.map(fn key ->
      with({direction, key} when direction in [:asc, :desc] <- key, do: key)
    end)
    |> Enum.reject(&(is_struct(&1, Expr) or Options.name!(&1) in names))
    |> case do
      [] ->
        :ok

      [unknown | _] ->
        details = %{
          reason: :unknown_field,
          path: [Options.name!(unknown)],
          hint: ":order_by takes the names of the result: #{Enum.join(names, ", ")}"
        }

        {:error, Error.new(:invalid_expression, operation, details)}
    end
  end

  @doc "Orders and shortens the table of groups before the deadline, if there is one."
  def arrange(table, order_by, limit, deadline \\ nil)

  def arrange({:ok, table}, order_by, limit, deadline) do
    cond do
      order_by -> order(table, order_by, limit, deadline)
      limit -> Array.slice(table, 0, limit)
      true -> {:ok, table}
    end
  end

  def arrange(error, _order_by, _limit, _deadline), do: error

  defp order(table, order_by, limit, nil), do: Array.sort_within(table, order_by, limit, nil)

  defp order(table, order_by, limit, deadline),
    do: Request.within(deadline, :group_by, &Array.sort_within(table, order_by, limit, &1))

  @doc "Turns the single row of a result without keys into a map with the names as given."
  def to_map({:ok, table}, aggregates, opts) do
    with {:ok, [row]} <- Array.to_rows(table, structs: opts[:structs]),
         do: {:ok, Map.new(aggregates, fn {name, _} -> {name, row[Options.name!(name)]} end)}
  end

  def to_map(error, _aggregates, _opts), do: error
end
