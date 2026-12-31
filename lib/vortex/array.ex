defmodule Vortex.Array do
  @moduledoc """
  An immutable native array. Arrays can be sent between BEAM processes and
  remain valid after the originating file is closed.

  Construction and conversion copy between BEAM terms and native arrays.
  `to_list/2`, `to_rows/2` and `to_columns/2` enforce row and byte budgets.

  ## Dates, times and decimals

  Constructors accept `Date`, `Time`, `NaiveDateTime`, `DateTime` and `Decimal` as well as
  stored integers, and fail when a column's unit or scale would lose precision. A `DateTime`
  stores its instant; the zone name belongs to the column.

  Values are read as these structs, with every `DateTime` in UTC. Nanoseconds and durations
  have no exact struct and stay integers. Pass `structs: false` to read the stored integers
  instead, which is faster for large results.
  """

  import Kernel, except: [min: 2, max: 2]
  alias Vortex.{DType, Error, Native, Options}

  # One native call decodes at most 64 MiB, at 16 bytes a value and more for strings. Larger
  # tables are decoded by column, and columns that are still too large in parts, which the
  # result keeps as chunks.
  @call_bytes 64 * 1024 * 1024
  @part_rows 65_536
  # How many values tell the type of a column, if it is one of `DType.guessable?/1`.
  @first_rows 100
  @unlimited {0x7FFFFFFFFFFFFFFF, 0x7FFFFFFFFFFFFFFF}

  @behaviour Access

  @enforce_keys [:reference, :length, :dtype, :encoding, :nbytes]
  defstruct @enforce_keys

  @opaque t :: %__MODULE__{
            reference: reference(),
            length: non_neg_integer(),
            dtype: DType.t(),
            encoding: String.t(),
            nbytes: non_neg_integer()
          }

  @doc false
  def wrap({reference, length, dtype, encoding, nbytes}) do
    %__MODULE__{
      reference: reference,
      length: length,
      dtype: dtype,
      encoding: encoding,
      nbytes: nbytes
    }
  end

  def wrap(reference) when is_reference(reference) do
    {length, dtype, encoding, nbytes} = Native.array_info(reference)

    %__MODULE__{
      reference: reference,
      length: length,
      dtype: dtype,
      encoding: encoding,
      nbytes: nbytes
    }
  end

  defp extract_ref({reference, _length, _dtype, _encoding, _nbytes}), do: reference
  defp extract_ref(reference) when is_reference(reference), do: reference

  @doc "Returns the number of logical elements."
  @spec length(t()) :: non_neg_integer()
  def length(%__MODULE__{length: length}), do: length

  @doc "Returns the logical type, including field order and nullability."
  @spec dtype(t()) :: DType.t()
  def dtype(%__MODULE__{dtype: dtype}), do: dtype

  @doc "Returns the ID of the current in-memory representation."
  @spec encoding(t()) :: String.t()
  def encoding(%__MODULE__{encoding: encoding}), do: encoding

  @doc "Returns the upstream estimate of the size of the array buffers."
  @spec nbytes(t()) :: non_neg_integer()
  def nbytes(%__MODULE__{nbytes: nbytes}), do: nbytes

  @doc """
  Builds a vector from a proper list. Pass `:dtype` for empty or all-null
  values, byte strings, special floating-point values and nested data.

      iex> array = Vortex.Array.from_list!([1, nil, 3])
      iex> Vortex.Array.dtype(array)
      {:nullable, :i64}
      iex> Vortex.Array.sum(array)
      {:ok, 4}
  """
  @spec from_list(list(), keyword()) :: {:ok, t()} | {:error, Error.t()}
  def from_list(values, opts \\ []) when is_list(values) do
    opts = Options.validate!(opts, dtype: nil)

    with :error <- guessed_list(values, opts[:dtype]),
         {:ok, dtype} <- infer(values, DType.normalize(opts[:dtype]), nil, :from_list) do
      decode_list(values, dtype, @part_rows) |> from_native(:from_list)
    end
  end

  # Finding the type of lists and maps takes about as long as building an array of them. So the
  # first ones tell the type, and if that is wrong, building fails and all are looked at.
  defp guessed_list([first | _] = values, nil) when is_list(first) or is_map(first) do
    with {first, [_ | _]} <- Enum.split(values, @first_rows),
         {:ok, dtype} <- DType.infer(first),
         true <- DType.guessable?(dtype),
         {:ok, encoded} <- Native.array_from_list(values, dtype) do
      {:ok, wrap(encoded)}
    else
      _ -> :error
    end
  end

  defp guessed_list(_values, _dtype), do: :error

  @doc "Builds a vector or raises a typed error."
  @spec from_list!(list(), keyword()) :: t()
  def from_list!(values, opts \\ []), do: Error.unwrap!(from_list(values, opts))

  @type name :: String.t() | atom()
  @type column :: list() | Range.t() | t()

  @typedoc "A column to sort by, see `sort/2`."
  @type sort_key :: name() | Vortex.Expr.t() | {:asc | :desc, name() | Vortex.Expr.t()}

  @doc """
  Builds a table from a map, a keyword list or ordered `{name, values}` pairs. The columns of a
  map are sorted by name unless an ordered `:schema` is supplied.

  A column is a list, a range or an existing array of the same length, for example one built
  by `from_buffer/3`. Arrays are shared, not copied. Column types are inferred from the values
  unless `:schema` states them, as in `schema: [id: :u64, name: {:nullable, :utf8}]`. Names may
  be atoms; they are stored and returned as strings.

      iex> table = Vortex.Array.from_columns!(id: 1..3, name: ["ada", nil, "bob"])
      iex> Vortex.Array.dtype(table)
      {:struct, [{"id", :i64}, {"name", {:nullable, :utf8}}]}
      iex> Vortex.Array.to_columns!(table)
      %{"id" => [1, 2, 3], "name" => ["ada", nil, "bob"]}
  """
  @spec from_columns([{name(), column()}] | %{name() => column()}, keyword()) ::
          {:ok, t()} | {:error, Error.t()}
  def from_columns(columns, opts \\ []) when is_list(columns) or is_map(columns),
    do: from_columns(columns, opts, :from_columns)

  defp from_columns(columns, opts, operation) do
    schema = Options.validate!(opts, schema: nil)[:schema]
    schema = schema && DType.normalize_fields(schema)

    with {:ok, pairs} <- ordered_pairs(columns, schema, operation),
         {:ok, encoded} <- column_inputs(pairs, schema, operation) do
      decode_columns(encoded)
      |> from_native(operation)
      |> uneven(pairs, operation)
      |> not_text(pairs)
    end
  end

  defp decode_columns(columns) do
    lists = Enum.count(columns, &is_list(elem(&1, 2)))

    if lists > 1 and
         length_exceeds?(
           Enum.find_value(columns, &(is_list(elem(&1, 2)) && elem(&1, 2))),
           Kernel.min(@part_rows, div(@call_bytes, lists * 16))
         ) do
      decode_each(columns)
    else
      case Native.array_from_columns(columns) do
        {:error, reason} when lists > 0 ->
          if too_large?(reason), do: decode_each(columns), else: {:error, reason}

        result ->
          result
      end
    end
  end

  defp length_exceeds?([_ | rest], n) when n > 0, do: length_exceeds?(rest, n - 1)
  defp length_exceeds?([_ | _], 0), do: true
  defp length_exceeds?(_, _), do: false

  defp decode_each(columns) do
    Enum.reduce_while(columns, [], fn
      {name, dtype, values}, built when is_list(values) ->
        case decode_list(values, dtype, @part_rows) do
          {:ok, encoded} -> {:cont, [{name, dtype, extract_ref(encoded)} | built]}
          {:error, {code, _field, row}} -> {:halt, {:error, {code, name, row}}}
          error -> {:halt, error}
        end

      column, built ->
        {:cont, [column | built]}
    end)
    |> case do
      {:error, _} = error -> error
      built -> built |> Enum.reverse() |> Native.array_from_columns()
    end
  end

  defp decode_list(values, dtype, part_rows) do
    result = Native.array_from_list(values, dtype)

    with {:error, reason} <- result,
         true <- too_large?(reason) and match?([_, _ | _], values) do
      part_rows = Kernel.min(part_rows, div(Kernel.length(values) + 1, 2))

      values
      |> Stream.chunk_every(part_rows)
      |> Enum.reduce_while({0, []}, fn part, {first, built} ->
        case decode_list(part, dtype, part_rows) do
          {:ok, encoded} -> {:cont, {first + part_rows, [extract_ref(encoded) | built]}}
          {:error, {code, field, row}} -> {:halt, {:error, {code, field, first + row}}}
          error -> {:halt, error}
        end
      end)
      |> case do
        {:error, _} = error -> error
        {_, [any | _] = built} -> Native.array_concat(any, Enum.reverse(built), @unlimited)
      end
    else
      _ -> result
    end
  end

  defp too_large?(reason),
    do: reason == :resource_limit or match?({:resource_limit, _, _}, reason)

  # The native decoder reports columns of different lengths without naming them.
  defp uneven({:error, %Error{code: :schema_mismatch} = error}, [{first, _} | _] = pairs, op)
       when not is_map_key(error.details, :field) do
    sizes = Enum.map(pairs, fn {name, values} -> {name, size(values)} end)
    [{^first, rows} | _] = sizes

    case Enum.find(sizes, fn {_name, size} -> size != rows end) do
      nil ->
        {:error, error}

      {name, size} ->
        reason = "it has #{size} rows but #{inspect(first)} has #{rows}"
        {:error, Error.new(:schema_mismatch, op, %{field: name, reason: reason})}
    end
  end

  defp uneven(result, _pairs, _operation), do: result

  # Raw IDs and other bytes look like text in Elixir.
  defp not_text({:error, %Error{details: %{field: field, row: row}} = error} = result, pairs) do
    with values when is_list(values) <- Map.new(pairs)[field],
         value when is_binary(value) and error.code == :schema_mismatch <- Enum.at(values, row),
         false <- String.valid?(value) do
      hint = "the bytes are not valid text; declare the column as :binary, or :uuid, in :schema"
      Error.with_hint(result, hint)
    else
      _ -> result
    end
  end

  defp not_text(result, _pairs), do: result

  defp size(%__MODULE__{length: length}), do: length
  defp size(values), do: Kernel.length(values)

  @doc "Builds a table or raises a typed error."
  @spec from_columns!([{name(), column()}] | %{name() => column()}, keyword()) :: t()
  def from_columns!(columns, opts \\ []), do: Error.unwrap!(from_columns(columns, opts))

  @doc """
  Builds a column from a binary of native-endian values, much faster than from a list.

  The dtype is a fixed-width one: an integer, a float, `:bool` (one byte per value, 0 or 1),
  `{:date, unit}`, `{:time, unit}`, `{:timestamp, unit, zone}`, `{:duration, unit}`, or a
  `{:fixed_size_list, dtype, size}` of one of these with its elements in row order. Use
  `from_columns/2` to combine columns into a table.

  Text and bytes (`:utf8` and `:binary`) have values of any length. `data` holds them one after
  the other, and `:offsets` is a binary of native-endian 32-bit integers: where the first value
  begins, and then where each value ends. This is the layout of Arrow.

  `:validity` is a binary with one byte per value or list element, where 0 marks a null.
  It requires a nullable dtype. For lists, the element dtype must be nullable.

      iex> data = <<1.5::float-64-native, 0.0::float-64-native>>
      iex> {:ok, array} = Vortex.Array.from_buffer(data, {:nullable, :f64}, validity: <<1, 0>>)
      iex> Vortex.Array.to_list!(array)
      [1.5, nil]

      iex> offsets = for offset <- [0, 2, 5], into: <<>>, do: <<offset::32-native>>
      iex> Vortex.Array.from_buffer!("euasia", :utf8, offsets: offsets) |> Vortex.Array.to_list!()
      ["eu", "asi"]
  """
  @spec from_buffer(binary(), DType.t(), keyword()) :: {:ok, t()} | {:error, Error.t()}
  def from_buffer(data, dtype, opts \\ []) when is_binary(data) do
    opts = Options.validate!(opts, validity: nil, offsets: nil)
    {validity, offsets} = {opts[:validity], opts[:offsets]}

    for {name, value} <- opts,
        not (is_nil(value) or is_binary(value)),
        do: raise(ArgumentError, "#{inspect(name)} must be a binary or nil")

    if(offsets,
      do: Native.array_from_text(data, offsets, validity, dtype),
      else: Native.array_from_buffer(data, validity, dtype)
    )
    |> from_native(:from_buffer)
  end

  @doc "Builds a column from a binary or raises a typed error."
  @spec from_buffer!(binary(), DType.t(), keyword()) :: t()
  def from_buffer!(data, dtype, opts \\ []),
    do: Error.unwrap!(from_buffer(data, dtype, opts))

  @doc """
  Copies a fixed-width column into `{data, validity}`, the inverse of `from_buffer/3`.

  `data` holds native-endian values, and zeros where a value is null. `validity` is nil when
  there are no nulls. Otherwise it holds one byte per value or list element, 0 for a null. A
  null list marks all of its elements. `:max_rows` and `:max_bytes` bound `data`.
  """
  @spec to_buffer(t(), keyword()) :: {:ok, {binary(), binary() | nil}} | {:error, Error.t()}
  def to_buffer(%__MODULE__{} = array, opts \\ []) do
    {limits, _} = Options.limits!(opts)

    Error.translate(Native.array_buffer([array.reference], nil, limits), :to_buffer)
    |> Error.limited(limits, array.length)
  end

  @doc "Copies a fixed-width column into binaries or raises a typed error."
  @spec to_buffer!(t(), keyword()) :: {binary(), binary() | nil}
  def to_buffer!(array, opts \\ []), do: Error.unwrap!(to_buffer(array, opts))

  @doc """
  Joins arrays of the same dtype, in order, without copying their buffers. The result stays
  chunked; `canonicalize/1` makes it contiguous. `:max_rows` and `:max_bytes` bound it.
  """
  @spec concat([t(), ...], keyword()) :: {:ok, t()} | {:error, Error.t()}
  def concat([%__MODULE__{} = first | _] = arrays, opts \\ []) do
    {limits, _} = Options.limits!(opts)

    case Enum.find(arrays, &(&1.dtype != first.dtype)) do
      nil ->
        references = Enum.map(arrays, & &1.reference)

        case Native.array_concat(first.reference, references, limits) |> from_native(:concat) do
          {:error, %Error{code: :resource_limit}} = error ->
            rows = Enum.reduce(arrays, 0, &(&1.length + &2))
            Error.limited(error, limits, rows)

          result ->
            result
        end

      other ->
        {path, reason} = DType.first_difference(first.dtype, other.dtype)
        {:error, Error.new(:schema_mismatch, :concat, %{path: path, reason: reason})}
    end
  end

  @doc "Joins arrays or raises a typed error."
  @spec concat!([t(), ...], keyword()) :: t()
  def concat!(arrays, opts \\ []), do: Error.unwrap!(concat(arrays, opts))

  @doc """
  Builds a table from a list of maps with the same string or atom keys.

  Options:

    * `:schema` - as in `from_columns/2`. It also allows an empty list.
    * `:missing` - `:error` by default. With `nil`, a row may leave out keys that other rows or
      the schema have, and gets nulls there.

      iex> table = Vortex.Array.from_rows!([%{id: 1, ok: true}, %{id: 2, ok: false}])
      iex> Vortex.Array.to_rows!(table)
      [%{"id" => 1, "ok" => true}, %{"id" => 2, "ok" => false}]
      iex> table = Vortex.Array.from_rows!([%{id: 1}, %{id: 2, note: "new"}], missing: nil)
      iex> Vortex.Array.to_columns!(table)
      %{"id" => [1, 2], "note" => [nil, "new"]}
  """
  @spec from_rows([map()], keyword()) :: {:ok, t()} | {:error, Error.t()}
  def from_rows(rows, opts \\ []) when is_list(rows) do
    {missing, opts} =
      opts |> Options.validate!(schema: nil, missing: :error) |> Keyword.pop(:missing)

    schema = opts[:schema]

    if missing not in [nil, :error],
      do: raise(ArgumentError, ":missing must be nil or :error")

    case rows do
      [] when is_list(schema) ->
        from_columns(Enum.map(schema, &{elem(&1, 0), []}), opts, :from_rows)

      [] ->
        bad_rows("there are no rows to infer a type from", "pass :schema")

      _ when is_list(schema) and schema != [] ->
        fields = DType.normalize_fields(schema)
        missing_nil = is_nil(missing)

        case decode_rows(rows, fields, missing_nil) do
          {:ok, encoded} ->
            {:ok, wrap(encoded)}

          {:error, {:schema_mismatch, _, _}} ->
            from_rows_fallback(rows, schema, missing, opts)

          error ->
            from_native(error, :from_rows)
        end

      _ ->
        # The slower path also explains what is wrong.
        with :error <- inferred_rows(rows, schema, missing),
             do: from_rows_fallback(rows, schema, missing, opts)
    end
  end

  # Without `missing: nil`, rows with other keys than the first are an error.
  defp inferred_rows(rows, nil, missing) do
    gaps = is_nil(missing)

    with :error <- guessed_rows(rows, gaps),
         {:ok, columns} <- Native.array_infer_rows(rows, gaps),
         {:ok, fields} <- inferred_fields(columns, gaps),
         {:ok, encoded} <- decode_rows(rows, fields, gaps) do
      {:ok, wrap(encoded)}
    else
      {:ok, %__MODULE__{}} = array -> array
      _ -> :error
    end
  end

  defp inferred_rows(_rows, _schema, _missing), do: :error

  # The first rows tell the types of columns, as in `guessed_list/2`. Here, nulls are allowed in
  # all of them, and columns that turn out to have none are not nullable.
  defp guessed_rows(rows, gaps) do
    with {first, [_ | _]} <- Enum.split(rows, @first_rows),
         {:ok, columns} <- Native.array_infer_rows(first, gaps),
         {[_ | _] = guessed, others} <- Enum.split_with(columns, &DType.guessable?(elem(&1, 1))),
         keys = Enum.map(others, &elem(&1, 0)),
         {:ok, dtypes} <- if(keys == [], do: {:ok, []}, else: Native.array_infer_keys(rows, keys)),
         guessed = Enum.map(guessed, fn {key, dtype} -> {key, DType.nullable(dtype)} end),
         {:ok, fields} <- inferred_fields(guessed ++ Enum.zip(keys, dtypes), gaps),
         {:ok, encoded} <- Native.array_from_rows(rows, fields, gaps, true) do
      {:ok, wrap(encoded)}
    else
      _ -> :error
    end
  end

  # The fields in the order in which `from_rows_fallback/4` passes them to `from_columns/2`.
  defp inferred_fields(columns, gaps) do
    columns = if gaps, do: columns, else: Enum.sort(columns)
    fields = Enum.map(columns, fn {key, dtype} -> {Options.name!(key), dtype} end)
    fields = if gaps, do: Enum.sort_by(fields, &elem(&1, 0)), else: fields
    names = Enum.map(fields, &elem(&1, 0))

    if names != [] and Enum.all?(names, &String.valid?/1) and Enum.uniq(names) == names,
      do: {:ok, fields},
      else: :error
  end

  defp decode_rows(rows, fields, missing_nil) do
    part_rows = div(@call_bytes, Kernel.length(fields) * 32)
    decode_rows(rows, fields, missing_nil, Kernel.max(1, Kernel.min(@part_rows, part_rows)))
  end

  defp decode_rows(rows, fields, missing_nil, part_rows) do
    result = Native.array_from_rows(rows, fields, missing_nil, false)

    with {:error, reason} <- result,
         true <- too_large?(reason) and match?([_, _ | _], rows) do
      rows
      |> Stream.chunk_every(part_rows)
      |> Enum.reduce_while({0, []}, fn part, {first, built} ->
        case decode_rows(part, fields, missing_nil, Kernel.max(1, div(part_rows, 2))) do
          {:ok, encoded} -> {:cont, {first + part_rows, [extract_ref(encoded) | built]}}
          {:error, {code, field, row}} -> {:halt, {:error, {code, field, first + row}}}
          error -> {:halt, error}
        end
      end)
      |> case do
        {:error, _} = error -> error
        {_, [any | _] = built} -> Native.array_concat(any, Enum.reverse(built), @unlimited)
      end
    else
      _ -> result
    end
  end

  defp from_rows_fallback(rows, schema, missing, opts) do
    case rows do
      _ when is_nil(missing) ->
        filled_rows(rows, schema, opts)

      [first | _] when is_map(first) and not is_struct(first) and map_size(first) > 0 ->
        keys = Map.keys(first)
        size = map_size(first)

        same? =
          &(is_map(&1) and map_size(&1) == size and Enum.all?(keys, fn k -> is_map_key(&1, k) end))

        case Enum.find_index(rows, &(not same?.(&1))) do
          nil ->
            columns = Map.new(keys, fn key -> {key, Enum.map(rows, &Map.fetch!(&1, key))} end)
            from_columns(columns, opts, :from_rows)

          row ->
            bad_rows(
              "row #{row} does not have the same keys as row 0",
              "pass missing: nil to fill the gaps with nulls"
            )
        end

      _ ->
        bad_rows("a row is not a plain map with keys", "pass a list of maps")
    end
  end

  defp filled_rows(rows, schema, opts) do
    case Enum.find_index(rows, &(not is_map(&1) or is_struct(&1))) do
      nil ->
        keys = rows |> Enum.reduce(%{}, &Map.merge(&2, &1)) |> Map.keys()
        known = MapSet.new(keys, &Options.name!/1)
        declared = Enum.map(schema || [], &Options.name!(elem(&1, 0)))
        keys = keys ++ Enum.reject(declared, &(&1 in known))
        columns = Enum.map(keys, fn key -> {key, Enum.map(rows, &Map.get(&1, key))} end)

        if columns == [],
          do: bad_rows("the rows have no keys", "pass :schema"),
          else: from_columns(Enum.sort_by(columns, &Options.name!(elem(&1, 0))), opts, :from_rows)

      row ->
        bad_rows("row #{row} is not a plain map", "pass a list of maps")
    end
  end

  defp bad_rows(reason, hint),
    do: {:error, Error.new(:schema_mismatch, :from_rows, %{reason: reason, hint: hint})}

  @doc "Builds a table from rows or raises a typed error."
  @spec from_rows!([map()], keyword()) :: t()
  def from_rows!(rows, opts \\ []), do: Error.unwrap!(from_rows(rows, opts))

  @doc """
  Returns a column of a table, so that `table["name"]` and `table[:name]` work. The column is an
  array that shares the memory of the table. An unknown name gives `nil`; `child/2` says why.

      iex> table = Vortex.Array.from_columns!(id: 1..3)
      iex> Vortex.Array.sum!(table[:id])
      6
  """
  @spec fetch(t(), name()) :: {:ok, t()} | :error
  @impl Access
  def fetch(%__MODULE__{} = _array, key) when is_integer(key),
    do: raise(ArgumentError, "use Vortex.Array.at/2 for a row, or a column name in []")

  def fetch(%__MODULE__{} = array, key) do
    name = Options.name!(key)

    with fields when is_list(fields) <- DType.fields(array.dtype),
         true <- List.keymember?(fields, name, 0),
         {:ok, column} <- child(array, name) do
      {:ok, column}
    else
      _ -> :error
    end
  end

  @doc false
  @impl Access
  def get_and_update(_array, _key, _fun), do: raise(ArgumentError, "a Vortex.Array is immutable")

  @doc false
  @impl Access
  def pop(_array, _key), do: raise(ArgumentError, "a Vortex.Array is immutable")

  @doc "Reads a single element at a zero-based position. Accepts `:structs`."
  @spec at(t(), non_neg_integer(), keyword()) :: {:ok, term()} | {:error, Error.t()}
  def at(%__MODULE__{} = array, position, opts \\ []) do
    position = Options.uint!(position, :position)
    opts = Options.validate!(opts, structs: true)

    Native.array_at(array.reference, position, 64 * 1024 * 1024, opts[:structs] != false)
    |> Error.translate(:at)
    |> structs(array.dtype, opts, :at)
  end

  @doc "Reads a single element or raises a typed error."
  @spec at!(t(), non_neg_integer(), keyword()) :: term()
  def at!(array, position, opts \\ []), do: Error.unwrap!(at(array, position, opts))

  @doc """
  Copies a native array into BEAM terms, within `:max_rows` (default 1,000,000) and
  `:max_bytes` (default 64 MiB). Dates, times and decimals become structs; pass
  `structs: false` to read their stored integers.
  """
  @spec to_list(t(), keyword()) :: {:ok, list()} | {:error, Error.t()}
  def to_list(%__MODULE__{} = array, opts \\ []), do: to_terms(array, array.dtype, %{}, opts)

  # `dtype` has the names of the fields as they are in the result, and `keys` those to replace.
  defp to_terms(array, dtype, keys, opts) do
    {limits, opts} = Options.limits!(opts, structs: true)

    Native.array_values(array.reference, limits, templates(opts), keys)
    |> Error.translate(:to_list)
    |> Error.limited(limits, array.length)
    |> case do
      {:ok, {values, true}} -> {:ok, values}
      {:ok, {values, false}} -> structs({:ok, values}, {:list, dtype}, opts, :to_list)
      error -> error
    end
  end

  # What the native library copies to make structs, or nil for stored values.
  defp templates(opts) do
    case opts[:structs] do
      false -> nil
      true -> DType.templates()
      _ -> raise ArgumentError, ":structs must be a boolean"
    end
  end

  @doc "Copies an array into BEAM terms or raises a typed error."
  @spec to_list!(t(), keyword()) :: list()
  def to_list!(array, opts \\ []), do: Error.unwrap!(to_list(array, opts))

  @doc """
  Copies a table to a list of maps, one per row. Accepts the options of `to_list/2` and `:keys`:

    * `:strings` - names are strings, the default;
    * `:atoms` - names are atoms. They are created when they do not exist, and are never freed,
      so use this only for files whose columns you know;
    * `:atoms!` - names are atoms that exist already, and an unknown one raises.

      iex> table = Vortex.Array.from_columns!(id: [1, 2])
      iex> Vortex.Array.to_rows!(table, keys: :atoms)
      [%{id: 1}, %{id: 2}]
  """
  @spec to_rows(t(), keyword()) :: {:ok, [map()]} | {:error, Error.t()}
  def to_rows(array, opts \\ []) do
    {keys, opts} = Keyword.pop(opts, :keys, :strings)

    case DType.fields(dtype(array)) do
      fields when is_list(fields) ->
        {dtype, keys} = DType.key_names(array.dtype, keys)
        to_terms(array, dtype, keys, opts)

      _ ->
        not_a_table(:to_rows)
    end
  end

  defp not_a_table(operation) do
    hint = "this array is a single column; use to_list/2"
    {:error, Error.new(:unsupported_type, operation, %{hint: hint})}
  end

  @doc "Copies a table to a list of rows or raises a typed error."
  @spec to_rows!(t(), keyword()) :: [map()]
  def to_rows!(array, opts \\ []), do: Error.unwrap!(to_rows(array, opts))

  @doc """
  Copies a table into a map of column lists with string keys.

  Each field is projected natively and encoded directly into its column list, with a
  single cumulative `:max_bytes` budget across all fields. No intermediate row maps are
  built. Pass `:columns` with a list of field names to extract only those fields. A null
  parent row yields `nil` at that position in every column. Accepts `:structs`.
  """
  @spec to_columns(t(), keyword()) :: {:ok, %{String.t() => list()}} | {:error, Error.t()}
  def to_columns(%__MODULE__{} = array, opts \\ []) do
    {limits, opts} = Options.limits!(opts, columns: nil, structs: true)
    columns = opts[:columns]

    if not (is_nil(columns) or is_list(columns)),
      do: raise(ArgumentError, ":columns must be a list of field names")

    columns = columns && Enum.map(columns, &Options.name!/1)

    case DType.fields(dtype(array)) do
      dtype_fields when is_list(dtype_fields) ->
        with {:ok, columns} <-
               Native.array_columns(array.reference, columns, limits, templates(opts))
               |> Error.translate(:to_columns)
               |> Error.limited(limits, array.length) do
          stored = for {name, _values, false} <- columns, into: MapSet.new(), do: name
          columns = Map.new(columns, fn {name, values, _made} -> {name, values} end)
          fields = for {name, dtype} <- dtype_fields, name in stored, do: {name, {:list, dtype}}
          structs({:ok, columns}, {:struct, fields}, opts, :to_columns)
        end

      _ ->
        not_a_table(:to_columns)
    end
  end

  @doc "Copies a table into columns or raises a typed error."
  @spec to_columns!(t(), keyword()) :: %{String.t() => list()}
  def to_columns!(array, opts \\ []), do: Error.unwrap!(to_columns(array, opts))

  @doc "Takes a zero-based slice, clamping its end to the array length."
  @spec slice(t(), non_neg_integer(), non_neg_integer()) :: {:ok, t()} | {:error, Error.t()}
  def slice(%__MODULE__{} = array, position, count) do
    position = Options.uint!(position, :position)
    count = Options.uint!(count, :count)
    Native.array_slice(array.reference, position, count) |> from_native(:slice)
  end

  @doc "Takes a slice or raises a typed error."
  @spec slice!(t(), non_neg_integer(), non_neg_integer()) :: t()
  def slice!(array, position, count), do: Error.unwrap!(slice(array, position, count))

  @doc """
  Gathers positions in request order, retaining duplicates.

  Positions are a list, a range such as `0..99//10`, or a binary of unsigned 64-bit
  little-endian integers.

  `:max_rows` bounds the number of requested positions. `:max_bytes` bounds the
  index working memory (24 bytes per position), the estimated physical size of the
  gathered rows and the logical decoded size after duplicates are restored. A
  repeated large value therefore counts once per requested position. See the
  "Budgets" section of the operations guide.
  """
  @spec take(t(), [non_neg_integer()] | Range.t() | binary(), keyword()) ::
          {:ok, t()} | {:error, Error.t()}
  def take(%__MODULE__{} = array, indices, opts \\ [])
      when is_list(indices) or is_binary(indices) or is_struct(indices, Range) do
    {limits, _} = Options.limits!(opts)

    case encode_positions(indices) do
      {:ok, encoded} ->
        case Native.array_take(array.reference, encoded, limits) |> from_native(:take) do
          {:error, %Error{code: :resource_limit}} = error ->
            Error.limited(error, limits, take_count(indices))

          result ->
            result
        end

      {:error, _} = error ->
        error
    end
  end

  @doc false
  def encode_positions(indices) when is_list(indices) or is_binary(indices),
    do: {:ok, indices}

  def encode_positions(%Range{first: first, step: step} = range) do
    count = Range.size(range)

    cond do
      count == 0 ->
        {:ok, []}

      first < 0 or first + (count - 1) * step < 0 ->
        {:error, Error.new(:out_of_bounds, :take)}

      true ->
        {:ok, {:range, first, count, step}}
    end
  end

  defp take_count(indices) when is_list(indices), do: Kernel.length(indices)
  defp take_count(indices) when is_binary(indices), do: div(byte_size(indices), 8)
  defp take_count(%Range{} = range), do: Range.size(range)

  @doc "Gathers positions or raises a typed error."
  @spec take!(t(), [non_neg_integer()] | Range.t() | binary(), keyword()) :: t()
  def take!(array, indices, opts \\ []), do: Error.unwrap!(take(array, indices, opts))

  @doc """
  Keeps the rows where a predicate is true. The predicate is an expression over the array or a
  boolean array of the same length. Rows where it is null are dropped.

      iex> require Vortex
      iex> table = Vortex.Array.from_columns!(id: 1..4, status: [200, 500, nil, 503])
      iex> table |> Vortex.Array.filter!(Vortex.expr(status >= 500)) |> Vortex.Array.to_columns!()
      %{"id" => [2, 4], "status" => [500, 503]}
  """
  @spec filter(t(), t() | Vortex.Expr.t()) :: {:ok, t()} | {:error, Error.t()}
  def filter(%__MODULE__{} = array, %Vortex.Expr{} = predicate) do
    result =
      Vortex.Telemetry.span(:compute, :native, fn ->
        Native.array_filter_by(array.reference, predicate.ast) |> from_native(:filter)
      end)

    # In two steps, it is clear which one fails.
    with {:error, _} <- result,
         {:ok, mask} <- evaluate(array, predicate),
         do: filter(array, mask)
  end

  def filter(%__MODULE__{} = array, %__MODULE__{} = mask) do
    Native.array_filter(array.reference, mask.reference) |> from_native(:filter)
  end

  @doc "Filters or raises a typed error."
  @spec filter!(t(), t() | Vortex.Expr.t()) :: t()
  def filter!(array, predicate), do: Error.unwrap!(filter(array, predicate))

  @doc """
  Orders the rows of a table by one or more columns. Equal rows keep their order, and nulls come
  last.

  A key is a name or an expression, ascending unless written as `desc: key`. A list of keys
  orders by the first and then, among equal rows, by the next. Without keys, an array that is
  not a table is ordered by its values.

      iex> table = Vortex.Array.from_columns!(name: ["b", "a", "c"], score: [1, 2, 2])
      iex> table |> Vortex.Array.sort!([desc: :score, asc: :name]) |> Vortex.Array.to_columns!()
      %{"name" => ["a", "c", "b"], "score" => [2, 2, 1]}

  Sort a table before writing it by the columns that queries filter on: a filter can then skip
  most of the file.
  """
  @spec sort(t(), sort_key() | [sort_key()]) :: {:ok, t()} | {:error, Error.t()}
  def sort(%__MODULE__{} = array, keys \\ Vortex.Expr.root()),
    do: sort_within(array, keys, nil, nil)

  @doc false
  # Sorts in `left` milliseconds, or without a limit, and returns the first `count` rows, or all.
  def sort_within(array, keys, count, left) do
    {fields, descending} = sort_fields(nil, keys)

    with {:ok, input} <-
           array |> evaluate(%Vortex.Expr{ast: {:pack, fields}}) |> Error.during(:sort) do
      Native.array_sort(array.reference, input.reference, descending, count, left)
      |> from_native(:sort)
      |> explain_order()
    end
  end

  @doc """
  Whether the rows of a table are in the order that `sort/2` would give them, for the same keys.

  With `strict: true`, no two rows may have equal keys either.

      iex> table = Vortex.Array.from_columns!(at: [1, 1, 2], seq: [7, 8, 1])
      iex> Vortex.Array.is_sorted(table, [:at, :seq], strict: true)
      {:ok, true}
      iex> Vortex.Array.is_sorted(table, :seq)
      {:ok, false}
  """
  @spec is_sorted(t(), sort_key() | [sort_key()], keyword()) ::
          {:ok, boolean()} | {:error, Error.t()}
  def is_sorted(%__MODULE__{} = array, keys \\ Vortex.Expr.root(), opts \\ []) do
    strict = Options.validate!(opts, strict: false)[:strict]
    if not is_boolean(strict), do: raise(ArgumentError, ":strict must be a boolean")
    {fields, descending} = sort_fields(nil, keys)

    with {:ok, input} <-
           array |> evaluate(%Vortex.Expr{ast: {:pack, fields}}) |> Error.during(:is_sorted) do
      Native.array_in_order(input.reference, descending, strict)
      |> Error.translate(:is_sorted)
      |> explain_order()
    end
  end

  @doc "Whether rows are in order, or raises a typed error. See `is_sorted/3`."
  @spec is_sorted!(t(), sort_key() | [sort_key()], keyword()) :: boolean()
  def is_sorted!(array, keys \\ Vortex.Expr.root(), opts \\ []),
    do: Error.unwrap!(is_sorted(array, keys, opts))

  @doc """
  Finds where a value belongs in a column in ascending order, reading only a few of its rows.

  The result is the number of rows before the value, or with `side: :right` of those before or
  equal to it. So the rows from `a` up to but not including `b` are:

      iex> table = Vortex.Array.from_columns!(at: [10, 20, 20, 30], name: ["a", "b", "c", "d"])
      iex> at = Vortex.Array.child!(table, "at")
      iex> {:ok, first} = Vortex.Array.search_sorted(at, 20)
      iex> {:ok, last} = Vortex.Array.search_sorted(at, 30)
      iex> Vortex.Array.slice!(table, first, last - first) |> Vortex.Array.to_columns!()
      %{"at" => [20, 20], "name" => ["b", "c"]}

  Nulls come last, as `sort/2` puts them. The position in a column that is not in order means
  nothing; `is_sorted/3` checks that.
  """
  @spec search_sorted(t(), term(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, Error.t()}
  def search_sorted(%__MODULE__{} = array, value, opts \\ []) do
    side = Options.validate!(opts, side: :left)[:side]
    if side not in [:left, :right], do: raise(ArgumentError, ":side is :left or :right")

    Native.array_search(array.reference, value, side == :right)
    |> Error.translate(:search_sorted)
  end

  @doc "Finds where a value belongs or raises a typed error. See `search_sorted/3`."
  @spec search_sorted!(t(), term(), keyword()) :: non_neg_integer()
  def search_sorted!(array, value, opts \\ []),
    do: Error.unwrap!(search_sorted(array, value, opts))

  @doc false
  def explain_order({:error, %Error{code: :unsupported_type}} = error),
    do: Error.with_hint(error, "sort by numbers, booleans, text, times or UUIDs")

  def explain_order(result), do: result

  @doc false
  # The sort keys as numbered fields, and which of them are descending.
  def sort_fields(plan, keys) do
    keys =
      Enum.map(List.wrap(keys), fn
        {direction, key} when direction in [:asc, :desc] -> {direction, key}
        key -> {:asc, key}
      end)

    if keys == [], do: raise(ArgumentError, "expected a column to sort by")

    fields =
      Enum.with_index(keys, fn {_, key}, index ->
        # As an expression, a name may also be a column that the query leaves out.
        key = if is_struct(key, Vortex.Expr), do: key, else: Vortex.Expr.col(key)
        {:ok, ast} = Vortex.Scan.column(plan, key, :sort)
        {Integer.to_string(index), ast}
      end)

    {fields, Enum.map(keys, &(elem(&1, 0) == :desc))}
  end

  @doc "Orders rows or raises a typed error. See `sort/2`."
  @spec sort!(t(), sort_key() | [sort_key()]) :: t()
  def sort!(array, keys \\ Vortex.Expr.root()), do: Error.unwrap!(sort(array, keys))

  @doc """
  Groups the rows of a table in memory, as `Vortex.group_by/4` does for a query.

      iex> table = Vortex.Array.from_columns!(region: ["eu", "us", "eu"], amount: [1, 2, 3])
      iex> groups = Vortex.Array.group_by!(table, :region, total: {:sum, :amount})
      iex> Vortex.Array.to_rows!(groups)
      [%{"region" => "eu", "total" => 4}, %{"region" => "us", "total" => 2}]
  """
  @spec group_by(t(), Vortex.key() | [Vortex.key()], Vortex.aggregates(), keyword()) ::
          {:ok, t()} | {:error, Error.t()}
  def group_by(%__MODULE__{} = array, keys, aggregates \\ [], opts \\ []) do
    {limits, opts} = Options.limits!(opts, order_by: nil, limit: nil)
    limit = opts[:limit] && Options.uint!(opts[:limit], :limit)
    if keys == [], do: raise(ArgumentError, "expected a key; use aggregate/3 for all rows")

    with {:ok, groups} <- Vortex.Groups.new(keys, aggregates, nil, limits, :group_by),
         :ok <- Vortex.Groups.check_order(groups, opts[:order_by], :group_by) do
      array
      |> Vortex.Groups.of_array(groups, :group_by)
      |> Vortex.Groups.arrange(opts[:order_by], limit)
    end
  end

  @doc "Groups rows or raises a typed error. See `group_by/4`."
  @spec group_by!(t(), Vortex.key() | [Vortex.key()], Vortex.aggregates(), keyword()) :: t()
  def group_by!(array, keys, aggregates \\ [], opts \\ []),
    do: Error.unwrap!(group_by(array, keys, aggregates, opts))

  @doc """
  Computes several aggregates of a table in memory, as `Vortex.aggregate/3` does for a query.

      iex> table = Vortex.Array.from_columns!(ms: [10, nil, 30])
      iex> Vortex.Array.aggregate!(table, rows: :count, average: {:mean, :ms})
      %{rows: 3, average: 20.0}
  """
  @spec aggregate(t(), Vortex.aggregates(), keyword()) :: {:ok, map()} | {:error, Error.t()}
  def aggregate(%__MODULE__{} = array, aggregates, opts \\ []) do
    opts = Options.validate!(opts, structs: true)

    with {:ok, groups} <-
           Vortex.Groups.new([], aggregates, nil, {1, 64 * 1024 * 1024}, :aggregate) do
      array
      |> Vortex.Groups.of_array(groups, :aggregate)
      |> Vortex.Groups.to_map(aggregates, opts)
    end
  end

  @doc "Computes several aggregates or raises a typed error. See `aggregate/3`."
  @spec aggregate!(t(), Vortex.aggregates(), keyword()) :: map()
  def aggregate!(array, aggregates, opts \\ []),
    do: Error.unwrap!(aggregate(array, aggregates, opts))

  @doc """
  Adds columns to a table, or replaces those of the same name in their place. A column is an
  expression over the table, or values as in `from_columns/2`.

      iex> require Vortex
      iex> table = Vortex.Array.from_columns!(price: [2, 3], quantity: [5, 1])
      iex> table
      ...> |> Vortex.Array.with_columns!(total: Vortex.expr(price * quantity), note: ["a", "b"])
      ...> |> Vortex.Array.to_rows!()
      [
        %{"price" => 2, "quantity" => 5, "total" => 10, "note" => "a"},
        %{"price" => 3, "quantity" => 1, "total" => 3, "note" => "b"}
      ]
  """
  @spec with_columns(t(), %{name() => Vortex.Expr.t() | column()} | [{name(), term()}]) ::
          {:ok, t()} | {:error, Error.t()}
  def with_columns(%__MODULE__{} = array, columns) do
    added = Enum.map(columns, fn {name, value} -> {Options.name!(name), value} end)
    names = table_names!(array, "with_columns/2")
    order = Enum.uniq(names ++ Enum.map(added, &elem(&1, 0)))

    values =
      Map.new(for {name, value} <- added, not is_struct(value, Vortex.Expr), do: {name, value})

    if values == %{} do
      computed = Map.new(for {name, %Vortex.Expr{ast: ast}} <- added, do: {name, ast})
      fields = Enum.map(order, fn name -> {name, Map.get(computed, name, {:path, [name]})} end)
      pack(array, fields)
    else
      computed = for {name, %Vortex.Expr{ast: ast}} <- added, do: {name, ast}
      kept = for name <- names, not List.keymember?(added, name, 0), do: {name, {:path, [name]}}

      with {:ok, table} <- pack(array, kept ++ computed) do
        order
        |> Enum.map(fn name -> {name, Map.get_lazy(values, name, fn -> table[name] end)} end)
        |> from_columns([], :with_columns)
      end
    end
  end

  # A table of only new values has nothing to compute.
  defp pack(array, []), do: {:ok, array}
  defp pack(array, fields), do: evaluate(array, %Vortex.Expr{ast: {:pack, fields}})

  @doc "Adds columns or raises a typed error. See `with_columns/2`."
  @spec with_columns!(t(), %{name() => Vortex.Expr.t() | column()} | [{name(), term()}]) :: t()
  def with_columns!(array, columns), do: Error.unwrap!(with_columns(array, columns))

  @doc """
  Renames columns, given as `[old: :new]` or a map. The others keep their name and place.

      iex> table = Vortex.Array.from_columns!(id: [1], nm: ["a"])
      iex> table |> Vortex.Array.rename!(nm: :name) |> Vortex.Array.to_rows!()
      [%{"id" => 1, "name" => "a"}]
  """
  @spec rename(t(), %{name() => name()} | [{name(), name()}]) :: {:ok, t()} | {:error, Error.t()}
  def rename(%__MODULE__{} = array, names) do
    fields = for name <- table_names!(array, "rename/2"), do: {name, {:path, [name]}}

    with {:ok, fields} <- renamed(fields, names, :rename), do: pack(array, fields)
  end

  @doc "Renames columns or raises a typed error. See `rename/2`."
  @spec rename!(t(), %{name() => name()} | [{name(), name()}]) :: t()
  def rename!(array, names), do: Error.unwrap!(rename(array, names))

  @doc false
  def renamed(fields, names, operation) do
    names = Map.new(names, fn {from, to} -> {Options.name!(from), Options.name!(to)} end)

    case Map.keys(names) -- Enum.map(fields, &elem(&1, 0)) do
      [] ->
        fields = Enum.map(fields, fn {name, ast} -> {Map.get(names, name, name), ast} end)

        if fields != Enum.uniq_by(fields, &elem(&1, 0)),
          do: raise(ArgumentError, "two columns would have the same name")

        {:ok, fields}

      [name | _] ->
        {:error,
         Error.new(:invalid_expression, operation, %{reason: :unknown_field, path: [name]})}
    end
  end

  defp table_names!(array, function) do
    case DType.fields(array.dtype) do
      fields when is_list(fields) -> Enum.map(fields, &elem(&1, 0))
      _ -> raise ArgumentError, "#{function} needs a table, not a single column"
    end
  end

  @doc "Evaluates an expression in the native engine."
  @spec evaluate(t(), Vortex.Expr.t()) :: {:ok, t()} | {:error, Error.t()}
  def evaluate(%__MODULE__{} = array, %Vortex.Expr{ast: ast}) do
    Vortex.Telemetry.span(:compute, :native, fn ->
      Native.array_compute(array.reference, ast) |> from_native(:evaluate)
    end)
  end

  @doc "Evaluates an expression or raises a typed error."
  @spec evaluate!(t(), Vortex.Expr.t()) :: t()
  def evaluate!(array, expression), do: Error.unwrap!(evaluate(array, expression))

  @doc """
  Converts an array to another dtype, as `Vortex.Expr.cast/2` does.

      iex> [1, nil] |> Vortex.Array.from_list!() |> Vortex.Array.cast!(:f64) |> Vortex.Array.to_list!()
      [1.0, nil]
  """
  @spec cast(t(), DType.t()) :: {:ok, t()} | {:error, Error.t()}
  def cast(%__MODULE__{} = array, dtype),
    do: evaluate(array, Vortex.Expr.cast(Vortex.Expr.root(), dtype))

  @doc "Casts an array or raises a typed error."
  @spec cast!(t(), DType.t()) :: t()
  def cast!(array, dtype), do: Error.unwrap!(cast(array, dtype))

  @doc """
  Returns the storage array of an extension array, such as an unknown logical type opened
  from a file. The extension ID and metadata stay available through `dtype/1`.
  """
  @spec extension_storage(t()) :: {:ok, t()} | {:error, Error.t()}
  def extension_storage(%__MODULE__{} = array) do
    Native.array_extension_storage(array.reference) |> from_native(:extension_storage)
  end

  @doc """
  Wraps a storage array in an `{:extension, id, metadata, storage_dtype}` dtype. The
  storage dtype must equal the array's dtype exactly. Registered IDs resolve to their
  upstream plugin; unknown IDs are preserved with their metadata bytes.
  """
  @spec from_storage(t(), {:extension, String.t(), binary() | nil, DType.t()}) ::
          {:ok, t()} | {:error, Error.t()}
  def from_storage(%__MODULE__{} = storage, {:extension, _, _, _} = dtype) do
    Native.array_extension_wrap(storage.reference, dtype) |> from_native(:from_storage)
  end

  @doc "Returns extension storage or raises a typed error."
  @spec extension_storage!(t()) :: t()
  def extension_storage!(array), do: Error.unwrap!(extension_storage(array))

  @doc "Wraps storage in an extension dtype or raises a typed error."
  @spec from_storage!(t(), {:extension, String.t(), binary() | nil, DType.t()}) :: t()
  def from_storage!(storage, dtype), do: Error.unwrap!(from_storage(storage, dtype))

  @doc "Accesses a logical child by its field name or path."
  @spec child(t(), name() | [name()]) :: {:ok, t()} | {:error, Error.t()}
  def child(%__MODULE__{} = array, [_ | _] = path), do: evaluate(array, Vortex.Expr.path(path))

  def child(%__MODULE__{} = array, name) do
    name = Options.name!(name)

    case Native.array_field(array.reference, name) do
      {:ok, encoded} -> {:ok, wrap(encoded)}
      {:error, :invalid_expression} -> evaluate(array, Vortex.Expr.col(name))
      error -> Error.translate(error, :evaluate)
    end
  end

  @doc "Accesses a logical child or raises a typed error."
  @spec child!(t(), name() | [name()]) :: t()
  def child!(array, path), do: Error.unwrap!(child(array, path))

  for {function, description} <- [
        compress: "Applies the upstream adaptive compressor",
        canonicalize: "Converts to an upstream canonical representation",
        compact: "Canonicalizes and compacts eligible backing buffers"
      ] do
    @doc "#{description}."
    @spec unquote(function)(t()) :: {:ok, t()} | {:error, Error.t()}
    def unquote(function)(%__MODULE__{} = array) do
      Native.array_transform(array.reference, unquote(function)) |> from_native(unquote(function))
    end

    @doc "#{description} or raises a typed error."
    @spec unquote(:"#{function}!")(t()) :: t()
    def unquote(:"#{function}!")(array), do: Error.unwrap!(unquote(function)(array))
  end

  @doc "Describes the current in-memory encoding tree with bounded depth and node count."
  @spec tree(t(), keyword()) :: {:ok, map()} | {:error, Error.t()}
  def tree(%__MODULE__{} = array, opts \\ []) do
    opts = Options.validate!(opts, max_depth: 8, max_nodes: 128)
    depth = Options.uint!(opts[:max_depth], :max_depth, 0, 32)
    nodes = Options.uint!(opts[:max_nodes], :max_nodes, 1, 1024)
    Native.array_tree(array.reference, depth, nodes) |> Error.translate(:tree)
  end

  @doc "Returns existing statistics with exactness tags without computing missing ones."
  @spec stats(t()) :: {:ok, map()} | {:error, Error.t()}
  def stats(%__MODULE__{} = array),
    do: Native.array_stats(array.reference) |> Error.translate(:stats)

  for {function, description} <- [
        min: "Computes the minimum, skipping nulls and NaNs",
        max: "Computes the maximum, skipping nulls and NaNs",
        sum: "Computes the widened sum, skipping nulls and NaNs"
      ] do
    @doc "#{description}. Accepts `:structs`."
    @spec unquote(function)(t(), keyword()) :: {:ok, term()} | {:error, Error.t()}
    def unquote(function)(%__MODULE__{} = array, opts \\ []) do
      opts = Options.validate!(opts, structs: true)

      Native.array_reduce(array.reference, unquote(function))
      |> Error.translate(unquote(function))
      |> total(array)
      |> structs(array.dtype, opts, unquote(function))
    end

    @doc "#{description}, or raises a typed error."
    @spec unquote(:"#{function}!")(t(), keyword()) :: term()
    def unquote(:"#{function}!")(array, opts \\ []),
      do: Error.unwrap!(unquote(function)(array, opts))
  end

  # A sum of integers may leave their range on the way to a total inside it. Aggregates add in a
  # wider type.
  defp total({:error, %Error{code: :overflow}} = error, array) do
    case aggregate(array, [total: {:sum, Vortex.Expr.root()}], structs: false) do
      {:ok, %{total: total}} -> {:ok, total}
      _ -> error
    end
  end

  defp total(result, _array), do: result

  @doc "Counts null values. `length/1` counts all of them."
  @spec null_count(t()) :: {:ok, non_neg_integer()} | {:error, Error.t()}
  def null_count(%__MODULE__{} = array),
    do: Native.array_reduce(array.reference, :null_count) |> Error.translate(:null_count)

  @doc "Serializes an array as a Vortex file in memory."
  @spec to_binary(t(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def to_binary(%__MODULE__{} = array, opts \\ []) do
    {policy_opts, opts} = Keyword.split(opts, Vortex.Writer.policy_keys())
    timeout = Options.request!(opts)[:timeout]

    case Vortex.Writer.policy(policy_opts) do
      {:ok, policy} ->
        Vortex.Request.call(
          :to_binary,
          timeout,
          &Native.array_to_binary(array.reference, policy, &1, &2)
        )

      {:error, code} ->
        {:error, Error.new(code, :to_binary)}
    end
  end

  @doc "Serializes an array or raises a typed error."
  @spec to_binary!(t(), keyword()) :: binary()
  def to_binary!(array, opts \\ []), do: Error.unwrap!(to_binary(array, opts))

  @doc false
  def structs(result, dtype, opts, operation) do
    case opts[:structs] do
      false -> result
      true -> DType.structs(result, dtype, operation)
      _ -> raise ArgumentError, ":structs must be a boolean"
    end
  end

  @doc false
  def from_native({:ok, reference}, _operation), do: {:ok, wrap(reference)}
  def from_native(error, operation), do: Error.translate(error, operation)

  defp ordered_pairs(columns, schema, operation) do
    pairs = if is_map(columns), do: Enum.sort(columns), else: columns

    with {:ok, pairs} <- named_columns(pairs, operation) do
      by_name = Map.new(pairs)
      names = Enum.map(pairs, &elem(&1, 0))

      cond do
        pairs == [] ->
          bad_columns(operation, %{reason: "there are no columns"})

        map_size(by_name) != Kernel.length(pairs) ->
          bad_columns(operation, %{reason: "a column name appears twice"})

        is_nil(schema) ->
          {:ok, pairs}

        true ->
          order = Enum.map(schema, &elem(&1, 0))

          case {order -- names, names -- order} do
            {[], []} ->
              {:ok, Enum.map(order, &{&1, Map.fetch!(by_name, &1)})}

            {[name | _], _} ->
              bad_columns(operation, %{
                field: name,
                reason: "it is in the schema but not the data"
              })

            {[], [name | _]} ->
              bad_columns(operation, %{
                field: name,
                reason: "it is in the data but not the schema"
              })
          end
      end
    end
  end

  defp named_columns(pairs, operation) do
    Enum.reduce_while(pairs, [], fn
      {name, values}, acc when is_binary(name) or is_atom(name) ->
        name = Options.name!(name)

        cond do
          not String.valid?(name) ->
            {:halt, bad_columns(operation, %{reason: "a column name is not valid UTF-8"})}

          is_list(values) or is_struct(values, __MODULE__) ->
            {:cont, [{name, values} | acc]}

          is_struct(values, Range) ->
            {:cont, [{name, Enum.to_list(values)} | acc]}

          true ->
            hint = "a column is a list, a range or an array, and rows are a list of maps"

            {:halt,
             bad_columns(operation, %{field: name, reason: "it is not a column", hint: hint})}
        end

      _, _ ->
        {:halt, bad_columns(operation, %{reason: "expected {name, values} pairs"})}
    end)
    |> case do
      {:error, _} = error -> error
      reversed -> {:ok, Enum.reverse(reversed)}
    end
  end

  defp bad_columns(operation, details),
    do: {:error, Error.new(:schema_mismatch, operation, details)}

  defp column_inputs(pairs, schema, operation) do
    explicit = Map.new(schema || [])

    pairs
    |> Enum.reduce_while([], fn
      {name, %__MODULE__{} = array}, acc ->
        dtype = Map.get(explicit, name, array.dtype)
        {:cont, [{name, dtype, array.reference} | acc]}

      {name, values}, acc ->
        dtype = Map.get(explicit, name)

        with :error <- guessed_list(values, dtype),
             {:ok, dtype} <- infer(values, dtype, name, operation) do
          {:cont, [{name, dtype, values} | acc]}
        else
          {:ok, %__MODULE__{} = array} -> {:cont, [{name, array.dtype, array.reference} | acc]}
          error -> {:halt, error}
        end
    end)
    |> case do
      {:error, _} = error -> error
      reversed -> {:ok, Enum.reverse(reversed)}
    end
  end

  defp infer(values, nil, name, operation) do
    with :error <- DType.infer(values) do
      {reason, hint} = DType.infer_problem(values, if(name, do: ":schema", else: ":dtype"))
      details = %{reason: reason, hint: hint}
      details = if name, do: Map.put(details, :field, name), else: details
      {:error, Error.new(:schema_mismatch, operation, details)}
    end
  end

  defp infer(_values, dtype, _name, _operation), do: {:ok, dtype}
end

if Code.ensure_loaded?(Table.Reader) do
  defimpl Table.Reader, for: Vortex.Array do
    # Lets Kino.DataTable, VegaLite and others read a table directly. Values are converted
    # when the columns are traversed, within the default budgets of `to_columns/2`.
    def init(array) do
      case Vortex.DType.fields(Vortex.Array.dtype(array)) do
        fields when is_list(fields) ->
          names = Enum.map(fields, &elem(&1, 0))
          metadata = %{columns: names, count: Vortex.Array.length(array)}
          {:columns, metadata, Enum.map(names, &column(array, &1))}

        _ ->
          :none
      end
    end

    defp column(array, name) do
      Stream.flat_map([name], fn name ->
        Vortex.Array.to_columns!(array, columns: [name])[name]
      end)
    end
  end
end

defimpl Enumerable, for: Vortex.Array do
  # Reading rows one by one from native memory would be slow without looking so.
  def count(_array), do: refuse()
  def member?(_array, _value), do: refuse()
  def reduce(_array, _acc, _fun), do: refuse()
  def slice(_array), do: refuse()

  defp refuse do
    raise ArgumentError,
          "a Vortex.Array is not enumerable; convert it with Vortex.Array.to_rows!/2, " <>
            "to_columns!/2 or to_list!/2, or get its size with Vortex.Array.length/1"
  end
end

defimpl Inspect, for: Vortex.Array do
  import Inspect.Algebra

  def inspect(array, opts) do
    {label, type} =
      case array.dtype do
        {:struct, fields} -> {", schema: ", fields}
        dtype -> {", dtype: ", dtype}
      end

    concat(["#Vortex.Array<length: ", to_doc(array.length, opts), label, to_doc(type, opts), ">"])
  end
end
