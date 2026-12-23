defmodule Vortex.Input do
  @moduledoc false
  # Turns what `Vortex.write/3` accepts into one array or a stream of arrays with a schema.

  alias Vortex.{Array, Dataset, DType, Error, File, Scan}

  @scan_batch_rows 65_536

  @doc "Returns `{:ok, {:array, array}}`, `{:ok, {:batches, batches, schema}}` or an error."
  def prepare(data, schema, missing)
  def prepare(%Array{} = array, nil, _missing), do: {:ok, {:array, array}}

  def prepare(%Array{} = array, schema, _missing) do
    expected = if is_list(schema), do: {:struct, schema}, else: schema

    case DType.first_difference(DType.normalize(expected), Array.dtype(array)) do
      nil ->
        {:ok, {:array, array}}

      {path, reason} ->
        {:error, Error.new(:schema_mismatch, :write, %{path: path, reason: reason})}
    end
  end

  def prepare(%module{} = source, schema, _missing) when module in [File, Dataset, Scan] do
    plan = Vortex.scan(source)

    with {:ok, output} <- Scan.validate(plan),
         do:
           {:ok, {:batches, Vortex.stream!(plan, batch_size: @scan_batch_rows), schema || output}}
  end

  def prepare([], nil, _missing) do
    details = %{reason: "there is no data to infer a schema from", hint: "pass :schema"}
    {:error, Error.new(:schema_mismatch, :write, details)}
  end

  def prepare([], schema, _missing), do: {:ok, {:batches, [], schema}}

  def prepare(data, schema, missing) do
    case table(data, schema, missing) do
      :batches -> {:ok, {:batches, data |> gather() |> batches(schema, missing), schema}}
      {:ok, array} -> {:ok, {:array, array}}
      error -> error
    end
  end

  # One table, or :batches when `data` is a sequence of tables.
  defp table(%Array{} = array, _schema, _missing), do: {:ok, array}

  defp table(data, schema, _missing) when is_map(data) and not is_struct(data),
    do: columns(data, schema)

  defp table([{_name, _values} | _] = pairs, schema, _missing), do: columns(pairs, schema)

  defp table([first | _] = rows, schema, missing) when is_map(first) and not is_struct(first),
    do: Array.from_rows(rows, schema: schema, missing: missing)

  defp table(data, _schema, _missing) do
    if match?([%_{} | _], data) and not match?([%Array{} | _], data) do
      raise ArgumentError, "a row is a plain map; convert structs with Map.take/2"
    end

    if Enumerable.impl_for(data) do
      :batches
    else
      raise ArgumentError,
            "expected a Vortex.Array, columns, a list of rows, a query, or a stream of rows or batches; " <>
              "a batch is an array, columns or a list of rows"
    end
  end

  defp explain_later({:error, %Error{code: :schema_mismatch, details: details}} = error, schema)
       when schema != nil and not is_map_key(details, :hint),
       do: Error.with_hint(error, "the first rows decided the types; pass :schema to state them")

  defp explain_later(result, _schema), do: result

  defp columns(data, schema), do: Array.from_columns(data, schema: schema)

  @stream_rows 10_000

  # Collects single rows into batches. A map of lists is a batch of columns, as it always was,
  # unless a row came before it: from then on every map is a row. An empty map is always one.
  defp gather(data) do
    Stream.transform(
      data,
      fn -> {:open, 0, []} end,
      fn
        item, {kind, count, rows} when is_map(item) and not is_struct(item) ->
          cond do
            kind == :open and columns?(item) -> {[item], {:open, 0, []}}
            count + 1 == @stream_rows -> {[{:rows, Enum.reverse([item | rows])}], {:rows, 0, []}}
            true -> {[], {:rows, count + 1, [item | rows]}}
          end

        item, {:open, 0, []} ->
          {[item], {:open, 0, []}}

        _item, _rows ->
          raise ArgumentError, "a stream holds either rows or batches, not both"
      end,
      fn
        {_, 0, []} -> {[], nil}
        {_, _, rows} -> {[{:rows, Enum.reverse(rows)}], nil}
      end,
      fn _ -> :ok end
    )
  end

  defp columns?(map), do: map != %{} and Enum.all?(map, &column?(elem(&1, 1)))

  defp column?(values),
    do: is_list(values) or is_struct(values, Range) or is_struct(values, Array)

  # The first rows of a stream cannot tell which columns lack values later, so every column may.
  defp rows_table(rows, nil, missing) do
    with {:ok, first} <- table(rows, nil, missing),
         do: table(rows, DType.fields(DType.all_nullable(Array.dtype(first))), missing)
  end

  defp rows_table(rows, schema, missing), do: table(rows, schema, missing)

  # Every batch must have the same types, so those inferred for the first apply to the rest.
  defp batches(data, schema, missing) do
    Stream.transform(data, schema, fn batch, schema ->
      result =
        case batch do
          {:rows, rows} -> rows |> rows_table(schema, missing) |> explain_later(schema)
          batch -> table(batch, schema, missing)
        end

      case result do
        :batches -> raise ArgumentError, "a batch is an array, columns or a list of rows"
        {:ok, array} -> {[array], schema || Array.dtype(array) |> DType.fields()}
        {:error, error} -> raise error
      end
    end)
  end
end
