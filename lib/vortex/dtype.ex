defmodule Vortex.DType do
  @moduledoc """
  Logical descriptors for native columns and ordered table schemas.

  `:uuid` values are strings such as `"550e8400-e29b-41d4-a716-446655440000"`. When writing,
  their 16 bytes work too.

  Field names are UTF-8 binaries. Schemas given to this library may name fields with atoms,
  as in `[id: :u64, name: {:nullable, :utf8}]`; schemas it returns use strings. Nullability wraps the type it applies to, so
  `{:nullable, {:list, :u64}}` and `{:list, {:nullable, :u64}}` describe
  different values.
  """

  @type primitive ::
          :null
          | :bool
          | :i8
          | :i16
          | :i32
          | :i64
          | :u8
          | :u16
          | :u32
          | :u64
          | :f16
          | :f32
          | :f64
          | :utf8
          | :binary
          | :uuid
  @type t ::
          primitive()
          | {:nullable, t()}
          | {:struct, fields()}
          | {:list, t()}
          | {:fixed_size_list, t(), pos_integer()}
          | {:decimal, pos_integer(), integer()}
          | {:date | :time | :duration, :ns | :us | :ms | :seconds | :days}
          | {:timestamp, :ns | :us | :ms | :seconds, String.t() | nil}
          | {:extension, String.t(), binary() | nil, t()}
          | {:unsupported_type, String.t()}
  @type fields :: [{String.t() | atom(), t()}]

  @doc false
  # The first field whose dtype differs, as {path, reason}; nil when the dtypes are equal.
  # Paths use dots between struct fields and [] for list elements, as Arrow strict mode does.
  def first_difference(expected, actual, path \\ "")
  def first_difference(same, same, _path), do: nil

  def first_difference({:nullable, a}, {:nullable, b}, path), do: first_difference(a, b, path)

  def first_difference({:nullable, _}, _, path), do: {path, "nullable true becomes false"}
  def first_difference(_, {:nullable, _}, path), do: {path, "nullable false becomes true"}

  def first_difference({:struct, a}, {:struct, b}, path) when length(a) == length(b) do
    Enum.zip(a, b)
    |> Enum.find_value(fn {{name, left}, {other, right}} ->
      field = if path == "", do: name, else: path <> "." <> name

      if name == other,
        do: first_difference(left, right, field),
        else: {field, "field name becomes #{inspect(other)}"}
    end)
  end

  def first_difference({:list, a}, {:list, b}, path), do: first_difference(a, b, path <> "[]")

  def first_difference(a, b, path), do: {path, "type #{inspect(a)} becomes #{inspect(b)}"}

  @doc false
  # A function that turns the string keys of a row, also of the structs inside it, into atoms.
  # Returns nil when there is nothing to change.
  def key_names(_dtype, :strings), do: nil
  def key_names(dtype, :atoms), do: renamer(dtype, &String.to_atom/1)
  def key_names(dtype, :atoms!), do: renamer(dtype, &String.to_existing_atom/1)

  def key_names(_dtype, _keys),
    do: raise(ArgumentError, ":keys must be :strings, :atoms or :atoms!")

  defp renamer({:nullable, dtype}, to_atom) do
    with inner when inner != nil <- renamer(dtype, to_atom), do: &(&1 && inner.(&1))
  end

  defp renamer({:struct, fields}, to_atom) do
    fields = for {name, dtype} <- fields, do: {name, to_atom.(name), renamer(dtype, to_atom)}

    fn row ->
      Map.new(fields, fn
        {name, key, nil} -> {key, Map.fetch!(row, name)}
        {name, key, inner} -> {key, inner.(Map.fetch!(row, name))}
      end)
    end
  end

  defp renamer({:list, dtype}, to_atom), do: rename_each(renamer(dtype, to_atom))
  defp renamer({:fixed_size_list, dtype, _}, to_atom), do: rename_each(renamer(dtype, to_atom))
  defp renamer(_dtype, _to_atom), do: nil

  defp rename_each(nil), do: nil
  defp rename_each(inner), do: &Enum.map(&1, inner)

  @doc false
  # The same type with nulls allowed everywhere but in the row itself.
  def all_nullable({:struct, fields}),
    do: {:struct, for({name, dtype} <- fields, do: {name, nullable(dtype)})}

  def all_nullable(dtype), do: dtype

  defp nullable({:nullable, dtype}), do: nullable(dtype)
  defp nullable({:struct, _} = dtype), do: {:nullable, all_nullable(dtype)}
  defp nullable({:list, dtype}), do: {:nullable, {:list, nullable(dtype)}}
  defp nullable(dtype), do: {:nullable, dtype}

  @doc false
  def fields({:struct, fields}), do: fields
  def fields({:nullable, dtype}), do: fields(dtype)
  def fields(dtype), do: dtype

  @doc false
  # Turns atom field names into strings, at every depth. Other terms pass through, so that the
  # native decoder reports them.
  def normalize({:struct, fields}), do: {:struct, normalize_fields(fields)}
  def normalize({:nullable, dtype}), do: {:nullable, normalize(dtype)}
  def normalize({:list, dtype}), do: {:list, normalize(dtype)}
  def normalize({:fixed_size_list, dtype, size}), do: {:fixed_size_list, normalize(dtype), size}
  def normalize({:extension, id, meta, dtype}), do: {:extension, id, meta, normalize(dtype)}
  def normalize(dtype), do: dtype

  @doc false
  def normalize_fields(fields) when is_list(fields) do
    Enum.map(fields, fn
      {name, dtype} -> {Vortex.Options.name!(name), normalize(dtype)}
      _ -> raise ArgumentError, "expected an ordered schema such as [id: :u64, name: :utf8]"
    end)
  end

  def normalize_fields(_),
    do: raise(ArgumentError, "expected an ordered schema such as [id: :u64, name: :utf8]")

  @doc false
  # Says why `infer/1` failed, naming types and positions but no values.
  def infer_problem(values, option) do
    {_, problem} =
      values
      |> Enum.with_index()
      |> Enum.reduce_while({{false, :none}, nil}, fn {value, row}, {type, nil} ->
        case merge(type, type_of(value)) do
          :error -> {:halt, {type, {row, value}}}
          type -> {:cont, {type, nil}}
        end
      end)

    first = Enum.find(values, &(not is_nil(&1)))

    case problem do
      nil when is_nil(first) ->
        {"it has no values to infer a type from", "pass #{option}"}

      nil ->
        {"its #{kind(first)} have no values to infer a type from", "pass #{option}"}

      {row, value} ->
        cond do
          type_of(value) == :error and kind(value) in ["lists", "maps"] ->
            {"row #{row} holds #{kind(value)} whose types do not go together",
             "convert the values or pass #{option}"}

          type_of(value) == :error ->
            {"the type of #{kind(value)} is not inferred", "pass #{option}"}

          kind(value) == kind(first) ->
            {"the #{kind(value)} in row #{row} differ from those before",
             "convert the values or pass #{option}"}

          true ->
            {"it starts with #{kind(first)} but row #{row} holds #{kind(value)}",
             "convert the values or pass #{option}"}
        end
    end
  end

  defp kind(value) when is_integer(value), do: "integers"
  defp kind(value) when is_float(value), do: "floats"
  defp kind(value) when is_boolean(value), do: "booleans"
  defp kind(value) when is_atom(value), do: "atoms"
  defp kind(value) when is_binary(value), do: "strings"
  defp kind(value) when is_list(value), do: "lists"
  defp kind(%DateTime{time_zone: zone}), do: "DateTimes in #{zone}"
  defp kind(%module{}), do: "#{Kernel.inspect(module)} structs"
  defp kind(value) when is_map(value), do: "maps"
  defp kind(_value), do: "other terms"

  @doc false
  # Flat columns of one kind take a fast path. Others are merged value by value: integers and
  # floats become floats, atoms become text, and lists and maps combine what they hold. The
  # native decoder checks that text is valid UTF-8.
  def infer(values) do
    with :error <- infer(values, false) do
      values
      |> Enum.reduce_while({false, :none}, fn value, type ->
        case merge(type, type_of(value)) do
          :error -> {:halt, :error}
          type -> {:cont, type}
        end
      end)
      |> dtype_of()
    end
  end

  # A partial type is {nullable?, kind}. The kind :none stands for no values yet.
  defp type_of(nil), do: {true, :none}
  defp type_of(value) when is_boolean(value), do: {false, :bool}
  defp type_of(value) when is_integer(value), do: {false, :i64}
  defp type_of(value) when is_float(value), do: {false, :f64}
  defp type_of(value) when is_binary(value), do: {false, :utf8}
  defp type_of(value) when value in [:nan, :infinity, :neg_infinity], do: {false, :special}
  defp type_of(value) when is_atom(value), do: {false, :atom}
  defp type_of(%Date{}), do: {false, {:date, :days}}
  defp type_of(%Time{}), do: {false, {:time, :us}}
  defp type_of(%NaiveDateTime{}), do: {false, {:timestamp, :us, nil}}
  defp type_of(%DateTime{time_zone: "Etc/UTC"}), do: {false, {:timestamp, :us, "UTC"}}
  defp type_of(%DateTime{time_zone: zone}), do: {false, {:timestamp, :us, zone}}

  defp type_of(%Decimal{coef: coef, exp: exp}) when is_integer(coef) do
    digits = coef |> Integer.digits() |> length()
    {false, {:digits, max(digits + exp, 0), max(-exp, 0)}}
  end

  defp type_of(%_{}), do: :error

  defp type_of(values) when is_list(values) do
    Enum.reduce_while(values, {false, :none}, fn value, type ->
      case merge(type, type_of(value)) do
        :error -> {:halt, :error}
        type -> {:cont, type}
      end
    end)
    |> case do
      :error -> :error
      type -> {false, {:list, type}}
    end
  end

  defp type_of(map) when is_map(map) and map_size(map) > 0 do
    Enum.reduce_while(map, %{}, fn {name, value}, fields ->
      type = type_of(value)

      if (is_binary(name) or is_atom(name)) and type != :error,
        do: {:cont, Map.put(fields, Vortex.Options.name!(name), type)},
        else: {:halt, :error}
    end)
    |> case do
      fields when map_size(fields) == map_size(map) -> {false, {:struct, fields}}
      _ -> :error
    end
  end

  defp type_of(_value), do: :error

  defp merge(:error, _), do: :error
  defp merge(_, :error), do: :error

  defp merge({null_a, a}, {null_b, b}) do
    case merge_kinds(a, b) do
      :error -> :error
      kind -> {null_a or null_b, kind}
    end
  end

  defp merge_kinds(same, same), do: same
  defp merge_kinds(:none, kind), do: kind
  defp merge_kinds(kind, :none), do: kind

  defp merge_kinds(a, b) when a in [:i64, :f64, :special] and b in [:i64, :f64, :special],
    do: :f64

  defp merge_kinds(a, b) when a in [:utf8, :atom, :special] and b in [:utf8, :atom, :special],
    do: :utf8

  defp merge_kinds({:digits, whole_a, scale_a}, {:digits, whole_b, scale_b}),
    do: {:digits, max(whole_a, whole_b), max(scale_a, scale_b)}

  defp merge_kinds({:list, a}, {:list, b}) do
    with {_, _} = type <- merge(a, b), do: {:list, type}
  end

  defp merge_kinds({:struct, a}, {:struct, b}) when map_size(a) == map_size(b) do
    fields = Map.new(a, fn {name, type} -> {name, merge(type, Map.get(b, name, :error))} end)
    if Enum.any?(fields, &match?({_, :error}, &1)), do: :error, else: {:struct, fields}
  end

  defp merge_kinds(_, _), do: :error

  defp dtype_of(:error), do: :error

  defp dtype_of({nullable, kind}) do
    with {:ok, dtype} <- dtype_of_kind(kind),
         do: {:ok, if(nullable, do: {:nullable, dtype}, else: dtype)}
  end

  defp dtype_of_kind(:none), do: :error
  defp dtype_of_kind(:special), do: {:ok, :f64}
  defp dtype_of_kind(:atom), do: {:ok, :utf8}

  # 38 digits leave room for larger values in later batches.
  defp dtype_of_kind({:digits, whole, scale}) when whole + scale <= 76,
    do: {:ok, {:decimal, max(whole + scale, 38), scale}}

  defp dtype_of_kind({:digits, _, _}), do: :error

  defp dtype_of_kind({:list, type}) do
    with {:ok, dtype} <- dtype_of(type), do: {:ok, {:list, dtype}}
  end

  defp dtype_of_kind({:struct, fields}) do
    fields = for {name, type} <- Enum.sort(fields), do: {name, dtype_of(type)}

    if Enum.any?(fields, &match?({_, :error}, &1)),
      do: :error,
      else: {:ok, {:struct, for({name, {:ok, dtype}} <- fields, do: {name, dtype})}}
  end

  defp dtype_of_kind(dtype), do: {:ok, dtype}

  defp infer([nil | rest], _nullable), do: infer(rest, true)
  defp infer([value | _] = values, nullable) when is_float(value), do: floats(values, nullable)
  defp infer([value | _] = values, nullable) when is_integer(value), do: ints(values, nullable)
  defp infer([value | _] = values, nullable) when is_binary(value), do: texts(values, nullable)
  defp infer([value | _] = values, nullable) when is_boolean(value), do: bools(values, nullable)
  defp infer([%module{} | _] = values, nullable), do: calendar(module, values, nullable)
  defp infer(_values, _nullable), do: :error

  defp calendar(module, values, nullable) do
    dtype =
      case hd(values) do
        %Date{} -> {:date, :days}
        %Time{} -> {:time, :us}
        %NaiveDateTime{} -> {:timestamp, :us, nil}
        %DateTime{time_zone: "Etc/UTC"} -> {:timestamp, :us, "UTC"}
        %DateTime{time_zone: zone} -> {:timestamp, :us, zone}
        _ -> nil
      end

    zone = Map.get(hd(values), :time_zone)
    same? = &(is_struct(&1, module) and Map.get(&1, :time_zone) == zone)

    cond do
      is_nil(dtype) or not Enum.all?(values, &(is_nil(&1) or same?.(&1))) -> :error
      nullable or nil in values -> {:ok, {:nullable, dtype}}
      true -> {:ok, dtype}
    end
  end

  for {name, guard, dtype} <- [
        {:floats, :is_float, :f64},
        {:ints, :is_integer, :i64},
        {:texts, :is_binary, :utf8},
        {:bools, :is_boolean, :bool}
      ] do
    defp unquote(name)([value | rest], nullable) when unquote(guard)(value),
      do: unquote(name)(rest, nullable)

    defp unquote(name)([nil | rest], _nullable), do: unquote(name)(rest, true)
    defp unquote(name)([], false), do: {:ok, unquote(dtype)}
    defp unquote(name)([], true), do: {:ok, {:nullable, unquote(dtype)}}
    defp unquote(name)(_values, _nullable), do: :error
  end

  @doc false
  # Replaces stored values with calendar structs, Decimals and UUID text, wherever a dtype has an
  # exact one. Nanoseconds and durations have none and stay integers.
  def structs({:ok, values}, dtype, operation) do
    case converter(dtype) do
      nil -> {:ok, values}
      convert -> {:ok, convert.(values)}
    end
  catch
    {__MODULE__, code} ->
      hint = "a value has no exact Elixir struct; pass structs: false for the stored integers"
      {:error, Vortex.Error.new(code, operation, %{hint: hint})}
  end

  def structs(error, _dtype, _operation), do: error

  # The function that converts one value, or nil when the dtype has nothing to convert.
  defp converter({:nullable, dtype}), do: converter(dtype)
  defp converter({:list, dtype}), do: each(converter(dtype))
  defp converter({:fixed_size_list, dtype, _size}), do: each(converter(dtype))

  defp converter({:struct, fields}) do
    case for {name, dtype} <- fields, convert = converter(dtype), do: {name, convert} do
      [] ->
        nil

      converters ->
        present(fn row ->
          Enum.reduce(converters, row, fn {name, convert}, row ->
            %{row | name => convert.(Map.fetch!(row, name))}
          end)
        end)
    end
  end

  # Columns by name, of which a read may have selected only some.
  defp converter({:columns, fields}) do
    converters = Map.new(fields, fn {name, dtype} -> {name, converter(dtype)} end)

    fn columns ->
      Map.new(columns, fn {name, values} ->
        convert = converters[name]
        {name, if(convert, do: convert.(values), else: values)}
      end)
    end
  end

  defp converter(:uuid), do: present(&uuid/1)
  defp converter({:extension, "vortex.uuid", _metadata, _storage}), do: present(&uuid/1)

  defp converter({:date, :days}), do: present(&date/1)

  defp converter({:date, :ms}),
    do:
      present(&if(rem(&1, 86_400_000) == 0, do: date(div(&1, 86_400_000)), else: throw_inexact()))

  defp converter({:time, unit}) when unit in [:us, :ms, :seconds] do
    {factor, precision} = precision(unit)

    present(fn count ->
      micros = count * factor

      if micros in 0..86_399_999_999,
        do:
          Time.from_seconds_after_midnight(
            div(micros, 1_000_000),
            {rem(micros, 1_000_000), precision}
          ),
        else: throw({__MODULE__, :overflow})
    end)
  end

  defp converter({:timestamp, unit, zone}) when unit in [:us, :ms, :seconds] do
    unit = %{us: :microsecond, ms: :millisecond, seconds: :second}[unit]

    present(fn count ->
      case DateTime.from_unix(count, unit) do
        {:ok, value} when is_nil(zone) -> DateTime.to_naive(value)
        {:ok, value} -> value
        {:error, _} -> throw({__MODULE__, :overflow})
      end
    end)
  end

  defp converter({:decimal, _precision, scale}) do
    present(fn unscaled ->
      %Decimal{sign: if(unscaled < 0, do: -1, else: 1), coef: abs(unscaled), exp: -scale}
    end)
  end

  defp converter(_dtype), do: nil

  defp uuid(<<a::binary-4, b::binary-2, c::binary-2, d::binary-2, e::binary-6>>) do
    Enum.map_join([a, b, c, d, e], "-", &Base.encode16(&1, case: :lower))
  end

  defp each(nil), do: nil
  defp each(convert), do: present(fn values -> Enum.map(values, convert) end)

  defp present(convert) do
    fn
      nil -> nil
      value -> convert.(value)
    end
  end

  defp date(days) when days in -3_652_059..2_932_896, do: Date.add(~D[1970-01-01], days)
  defp date(_days), do: throw({__MODULE__, :overflow})

  defp throw_inexact, do: throw({__MODULE__, :invalid_cast})

  defp precision(:us), do: {1, 6}
  defp precision(:ms), do: {1_000, 3}
  defp precision(:seconds), do: {1_000_000, 0}
end
