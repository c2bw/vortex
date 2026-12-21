defmodule Vortex.Expr.Portable do
  @moduledoc false
  # A versioned, JSON-compatible form of this library's expression AST. It is private to
  # this library and is not an upstream protocol; the upstream format is the protobuf from
  # `Vortex.Expr.to_upstream/2`.

  alias Vortex.Error

  @version 1
  @max_depth 32
  @max_nodes 1_024
  @max_field_bytes 4_096

  @binary ~w(eq neq gt gte lt lte add subtract multiply divide float_divide and or coalesce list_contains)a
  @unary ~w(negate is_null is_valid lower byte_length list_length list_sum is_nan
           timestamp_to_date timestamp_to_time)a
  @zones ~w(convert_time_zone replace_time_zone)a
  # Functions with one plain option, and those without.
  @options %{
    start_of: [:week, :month, :quarter, :year],
    change_time_unit: [:ns, :us, :ms, :seconds],
    time_bucket: :integer,
    round: :integer,
    matches: :string
  }
  @calls ~w(year quarter month day weekday hour minute second floor ceil abs upper trim)a
  @string ~w(like ilike strpos)a
  @primitives ~w(null bool utf8 binary u8 u16 u32 u64 i8 i16 i32 i64 f16 f32 f64)a
  @units ~w(ns us ms seconds days)a
  # Value tags for structs, beside the module that reads them back.
  @calendar %{Date => "date", Time => "time", NaiveDateTime => "naive", DateTime => "datetime"}
  @integers ~w(u8 u16 u32 u64 i8 i16 i32 i64)a

  def version, do: @version

  def encode(ast), do: %{"version" => @version, "expr" => encode_node(ast)}

  defp encode_node(:expr_root), do: %{"op" => "root"}
  defp encode_node({:path, fields}), do: %{"op" => "path", "fields" => fields}

  defp encode_node({:literal, value, dtype}),
    do: %{"op" => "literal", "dtype" => dtype(dtype), "value" => value(value, dtype)}

  defp encode_node({:in_set, input, dtype, values}) do
    %{
      "op" => "in_set",
      "args" => [encode_node(input)],
      "dtype" => dtype(dtype),
      "values" => Enum.map(values, &value(&1, dtype))
    }
  end

  defp encode_node({:cast, input, dtype}),
    do: %{"op" => "cast", "args" => [encode_node(input)], "dtype" => dtype(dtype)}

  defp encode_node({:upstream, bytes}), do: %{"op" => "upstream", "bytes" => Base.encode64(bytes)}

  defp encode_node({:if_else, condition, then_value, else_value}),
    do: %{
      "op" => "if_else",
      "args" => Enum.map([condition, then_value, else_value], &encode_node/1)
    }

  defp encode_node({op, lhs, rhs}) when op in @binary or op in @string,
    do: %{"op" => Atom.to_string(op), "args" => [encode_node(lhs), encode_node(rhs)]}

  defp encode_node({op, input}) when op in @unary,
    do: %{"op" => Atom.to_string(op), "args" => [encode_node(input)]}

  defp encode_node({op, input, zone}) when op in @zones,
    do: %{"op" => Atom.to_string(op), "args" => [encode_node(input)], "zone" => zone}

  defp encode_node({:call, name, option, args}) do
    node = %{"op" => Atom.to_string(name), "args" => Enum.map(args, &encode_node/1)}

    case option do
      nil -> node
      option when is_atom(option) -> Map.put(node, "option", Atom.to_string(option))
      option -> Map.put(node, "option", option)
    end
  end

  defp encode_node({:pack, fields}),
    do: %{"op" => "pack", "fields" => Enum.map(fields, fn {n, ast} -> [n, encode_node(ast)] end)}

  defp encode_node({:exclude, input, names}),
    do: %{"op" => "exclude", "args" => [encode_node(input)], "names" => names}

  # Data types use tagged objects; primitives are their names.
  # A plain value has no dtype until it is applied.
  defp dtype(:infer), do: "infer"
  defp dtype(dtype) when dtype in @primitives, do: Atom.to_string(dtype)
  defp dtype({:nullable, inner}), do: %{"nullable" => dtype(inner)}
  defp dtype({:list, inner}), do: %{"list" => dtype(inner)}

  defp dtype({:fixed_size_list, inner, size}),
    do: %{"fixed_size_list" => dtype(inner), "size" => size}

  defp dtype({:struct, fields}),
    do: %{"struct" => Enum.map(fields, fn {n, d} -> [n, dtype(d)] end)}

  defp dtype({:decimal, precision, scale}), do: %{"decimal" => [precision, scale]}
  defp dtype({:timestamp, unit, zone}), do: %{"timestamp" => Atom.to_string(unit), "zone" => zone}

  defp dtype({kind, unit}) when kind in [:date, :time, :duration],
    do: %{Atom.to_string(kind) => Atom.to_string(unit)}

  defp dtype({:extension, id, metadata, storage}),
    do: %{
      "extension" => id,
      "metadata" => metadata && Base.encode64(metadata),
      "storage" => dtype(storage)
    }

  defp dtype(other), do: raise(ArgumentError, "unsupported dtype #{inspect(other)}")

  # Values follow their dtype. Floats keep non-finite values and the sign of zero as strings.
  defp value(nil, _), do: nil
  defp value(value, {:nullable, inner}), do: value(value, inner)
  defp value(%Decimal{} = value, _), do: %{"decimal" => to_string(value)}

  defp value(%module{} = value, _) when is_map_key(@calendar, module),
    do: %{@calendar[module] => module.to_iso8601(value)}

  defp value(value, :infer) when value in [:nan, :infinity, :neg_infinity],
    do: %{"float" => value(value, :f64)}

  defp value(value, :infer) when is_float(value) do
    case value(value, :f64) do
      "-0.0" -> %{"float" => "-0.0"}
      value -> value
    end
  end

  defp value(value, :infer) when is_binary(value),
    do: if(String.valid?(value), do: value, else: value(value, :binary))

  defp value(:nan, _), do: "nan"
  defp value(:infinity, _), do: "inf"
  defp value(:neg_infinity, _), do: "-inf"

  defp value(value, dtype) when dtype in [:f16, :f32, :f64] and is_float(value) and value == 0.0,
    do: if(<<value::float>> == <<-0.0::float>>, do: "-0.0", else: 0.0)

  defp value(value, :binary), do: %{"base64" => Base.encode64(value)}
  defp value(values, {:list, inner}), do: Enum.map(values, &value(&1, inner))
  defp value(values, {:fixed_size_list, inner, _}), do: Enum.map(values, &value(&1, inner))

  defp value(map, {:struct, fields}),
    do: Map.new(fields, fn {n, d} -> {n, value(Map.get(map, n), d)} end)

  defp value(value, {:extension, _, _, storage}), do: value(value, storage)
  defp value(value, _), do: value

  def decode(%{"version" => @version, "expr" => expr}) do
    {ast, _nodes} = parse(expr, 0, 0, ["expr"])
    {:ok, ast}
  catch
    {:invalid, reason, path} -> invalid(reason, path)
  end

  def decode(%{"version" => version}) when is_integer(version),
    do: invalid(:unsupported_version, ["version"])

  def decode(_), do: invalid(:missing_version, [])

  defp invalid(reason, path) do
    {:error,
     Error.new(:invalid_expression, :from_portable, %{reason: reason, path: Enum.reverse(path)})}
  end

  defp fail(reason, path), do: throw({:invalid, reason, path})

  defp parse(_, depth, _, path) when depth >= @max_depth, do: fail(:depth, path)
  defp parse(_, _, nodes, path) when nodes >= @max_nodes, do: fail(:nodes, path)

  defp parse(%{"op" => op} = node, depth, nodes, path) when is_binary(op) do
    nodes = nodes + 1
    path = [op | path]

    case {op, node} do
      {"root", _} ->
        {:expr_root, nodes}

      {"path", %{"fields" => [_ | _] = fields}} ->
        if Enum.all?(fields, &field?/1),
          do: {{:path, fields}, nodes},
          else: fail(:invalid_path, path)

      {"path", _} ->
        fail(:invalid_path, path)

      {"literal", %{"dtype" => dtype} = node} ->
        dtype = literal_dtype(dtype, path)
        {{:literal, parse_value(Map.get(node, "value"), dtype, path), dtype}, nodes}

      {"in_set", %{"args" => [input], "dtype" => dtype, "values" => [_ | _] = values}} ->
        dtype = literal_dtype(dtype, path)
        {input, nodes} = parse(input, depth + 1, nodes, path)
        {{:in_set, input, dtype, Enum.map(values, &parse_value(&1, dtype, path))}, nodes}

      {"cast", %{"args" => [input], "dtype" => dtype}} ->
        dtype = parse_dtype(dtype, 0, ["dtype" | path])
        {input, nodes} = parse(input, depth + 1, nodes, path)
        {{:cast, input, dtype}, nodes}

      {"upstream", %{"bytes" => bytes}} when is_binary(bytes) ->
        case Base.decode64(bytes) do
          {:ok, decoded} -> {{:upstream, decoded}, nodes}
          :error -> fail(:invalid_value, path)
        end

      {"exclude", %{"args" => [input], "names" => names}} when is_list(names) ->
        if not Enum.all?(names, &field?/1), do: fail(:invalid_path, path)
        {input, nodes} = parse(input, depth + 1, nodes, path)
        {{:exclude, input, names}, nodes}

      {"pack", %{"fields" => [_ | _] = fields}} ->
        names =
          Enum.map(fields, fn
            [name, _] -> if field?(name), do: name, else: fail(:invalid_path, path)
            _ -> fail(:invalid_value, path)
          end)

        if Enum.uniq(names) != names, do: fail(:invalid_path, path)

        {children, nodes} =
          parse_all(Enum.map(fields, &Enum.at(&1, 1)), depth, nodes, path)

        {{:pack, Enum.zip(names, children)}, nodes}

      {"if_else", %{"args" => [_, _, _] = args}} ->
        {[c, t, e], nodes} = parse_all(args, depth, nodes, path)
        {{:if_else, c, t, e}, nodes}

      {op, %{"args" => [input], "option" => option}} ->
        {name, option} = option(op, option, path)
        {input, nodes} = parse(input, depth + 1, nodes, path)
        {{:call, name, option, [input]}, nodes}

      {"concat", %{"args" => [_ | _] = args}} ->
        {args, nodes} = parse_all(args, depth, nodes, path)
        {{:call, :concat, nil, args}, nodes}

      {"rem", %{"args" => [_, _] = args}} ->
        {args, nodes} = parse_all(args, depth, nodes, path)
        {{:call, :rem, nil, args}, nodes}

      {op, %{"args" => [input], "zone" => zone}} when is_binary(zone) or is_nil(zone) ->
        tag = known(op, path)
        if tag not in @zones, do: fail(:arity, path)
        {input, nodes} = parse(input, depth + 1, nodes, path)
        {{tag, input, zone}, nodes}

      {op, %{"args" => args}} ->
        tag = known(op, path)

        case {tag, args} do
          {tag, [_, _]} when tag in @binary ->
            {[lhs, rhs], nodes} = parse_all(args, depth, nodes, path)
            {{tag, lhs, rhs}, nodes}

          {tag, [input, %{"op" => "literal"} = pattern]} when tag in @string ->
            {input, nodes} = parse(input, depth + 1, nodes, path)

            case parse(pattern, depth + 1, nodes, path) do
              {{:literal, value, :utf8} = literal, nodes} when is_binary(value) ->
                {{tag, input, literal}, nodes}

              _ ->
                fail(:invalid_value, path)
            end

          {tag, [input]} when tag in @calls ->
            {input, nodes} = parse(input, depth + 1, nodes, path)
            {{:call, tag, nil, [input]}, nodes}

          {tag, [input]} when tag in @unary ->
            {input, nodes} = parse(input, depth + 1, nodes, path)
            {{tag, input}, nodes}

          _ ->
            fail(:arity, path)
        end

      _ ->
        fail(:unknown_op, path)
    end
  end

  defp parse(_, _, _, path), do: fail(:invalid_node, path)

  defp parse_all(args, depth, nodes, path) do
    {parsed, nodes} =
      Enum.reduce(Enum.with_index(args), {[], nodes}, fn {arg, index}, {acc, nodes} ->
        {ast, nodes} = parse(arg, depth + 1, nodes, [Integer.to_string(index) | path])
        {[ast | acc], nodes}
      end)

    {Enum.reverse(parsed), nodes}
  end

  defp field?(name),
    do: is_binary(name) and String.valid?(name) and byte_size(name) <= @max_field_bytes

  defp literal_dtype("infer", _path), do: :infer
  defp literal_dtype(dtype, path), do: parse_dtype(dtype, 0, ["dtype" | path])

  # Reads the function and its option, which `Vortex.Expr` checked when it built the call.
  defp option(op, option, path) do
    {name, allowed} =
      Enum.find(@options, fn {name, _} -> Atom.to_string(name) == op end) ||
        fail(:unknown_op, path)

    cond do
      is_list(allowed) ->
        {name, Enum.find(allowed, &(Atom.to_string(&1) == option)) || fail(:invalid_value, path)}

      allowed == :integer and is_integer(option) and option in 0..86_400 ->
        {name, option}

      allowed == :string and is_binary(option) and String.valid?(option) ->
        {name, option}

      true ->
        fail(:invalid_value, path)
    end
  end

  defp known(op, path) do
    Enum.find(@binary ++ @unary ++ @calls ++ @string ++ @zones, &(Atom.to_string(&1) == op)) ||
      fail(:unknown_op, path)
  end

  defp parse_dtype(_, depth, path) when depth >= @max_depth, do: fail(:depth, path)

  defp parse_dtype(name, _, path) when is_binary(name),
    do: Enum.find(@primitives, &(Atom.to_string(&1) == name)) || fail(:invalid_dtype, path)

  defp parse_dtype(%{"nullable" => inner}, depth, path),
    do: {:nullable, parse_dtype(inner, depth + 1, path)}

  defp parse_dtype(%{"list" => inner}, depth, path),
    do: {:list, parse_dtype(inner, depth + 1, path)}

  defp parse_dtype(%{"fixed_size_list" => inner, "size" => size}, depth, path)
       when is_integer(size) and size > 0,
       do: {:fixed_size_list, parse_dtype(inner, depth + 1, path), size}

  defp parse_dtype(%{"struct" => fields}, depth, path) when is_list(fields) do
    {:struct,
     Enum.map(fields, fn
       [name, dtype] when is_binary(name) -> {name, parse_dtype(dtype, depth + 1, path)}
       _ -> fail(:invalid_dtype, path)
     end)}
  end

  defp parse_dtype(%{"decimal" => [precision, scale]}, _, _)
       when is_integer(precision) and is_integer(scale),
       do: {:decimal, precision, scale}

  defp parse_dtype(%{"timestamp" => unit, "zone" => zone}, _, path)
       when is_binary(zone) or is_nil(zone),
       do: {:timestamp, unit(unit, path), zone}

  defp parse_dtype(
         %{"extension" => id, "metadata" => metadata, "storage" => storage},
         depth,
         path
       )
       when is_binary(id) do
    metadata =
      case metadata && Base.decode64(metadata) do
        nil -> nil
        {:ok, bytes} -> bytes
        :error -> fail(:invalid_dtype, path)
      end

    {:extension, id, metadata, parse_dtype(storage, depth + 1, path)}
  end

  defp parse_dtype(%{} = map, _, path) when map_size(map) == 1 do
    case Map.to_list(map) do
      [{kind, unit}] when kind in ["date", "time", "duration"] ->
        {String.to_existing_atom(kind), unit(unit, path)}

      _ ->
        fail(:invalid_dtype, path)
    end
  end

  defp parse_dtype(_, _, path), do: fail(:invalid_dtype, path)

  defp unit(unit, path),
    do: Enum.find(@units, &(Atom.to_string(&1) == unit)) || fail(:invalid_dtype, path)

  # A struct can stand for the stored integer of any calendar or decimal dtype.
  defp parse_value(%{"decimal" => text} = value, dtype, path)
       when is_binary(text) and map_size(value) == 1 and
              (dtype == :infer or elem(dtype, 0) == :decimal) do
    if not Code.ensure_loaded?(Decimal), do: fail(:unsupported_value, path)

    case apply(Decimal, :parse, [text]) do
      {value, ""} -> value
      _ -> fail(:invalid_value, path)
    end
  end

  defp parse_value(value, dtype, path)
       when is_map(value) and map_size(value) == 1 and
              (dtype == :infer or elem(dtype, 0) in [:date, :time, :timestamp]) do
    [{tag, text}] = Map.to_list(value)

    case {Enum.find(@calendar, fn {_, name} -> name == tag end), text} do
      {{DateTime, _}, text} when is_binary(text) ->
        case DateTime.from_iso8601(text) do
          {:ok, value, _offset} -> value
          _ -> fail(:invalid_value, path)
        end

      {{module, _}, text} when is_binary(text) ->
        case module.from_iso8601(text) do
          {:ok, value} -> value
          _ -> fail(:invalid_value, path)
        end

      _ when dtype == :infer and tag == "float" and text in ["nan", "inf", "-inf", "-0.0"] ->
        parse_value(text, :f64, path)

      _ when dtype == :infer and tag == "base64" ->
        parse_value(value, :binary, path)

      _ ->
        fail(:invalid_value, path)
    end
  end

  defp parse_value(value, :infer, _)
       when is_number(value) or is_boolean(value) or is_binary(value),
       do: value

  defp parse_value(nil, dtype, _) when dtype != :infer, do: nil
  defp parse_value(value, {:nullable, inner}, path), do: parse_value(value, inner, path)
  defp parse_value("nan", float, _) when float in [:f16, :f32, :f64], do: :nan
  defp parse_value("inf", float, _) when float in [:f16, :f32, :f64], do: :infinity
  defp parse_value("-inf", float, _) when float in [:f16, :f32, :f64], do: :neg_infinity
  defp parse_value("-0.0", float, _) when float in [:f16, :f32, :f64], do: -0.0

  defp parse_value(value, float, _) when float in [:f16, :f32, :f64] and is_number(value),
    do: value / 1

  defp parse_value(%{"base64" => encoded}, :binary, path) do
    case Base.decode64(encoded) do
      {:ok, bytes} -> bytes
      :error -> fail(:invalid_value, path)
    end
  end

  defp parse_value(values, {:list, inner}, path) when is_list(values),
    do: Enum.map(values, &parse_value(&1, inner, path))

  defp parse_value(values, {:fixed_size_list, inner, _}, path) when is_list(values),
    do: Enum.map(values, &parse_value(&1, inner, path))

  defp parse_value(map, {:struct, fields}, path) when is_map(map),
    do: Map.new(fields, fn {n, d} -> {n, parse_value(Map.get(map, n), d, path)} end)

  defp parse_value(value, {:extension, _, _, storage}, path),
    do: parse_value(value, storage, path)

  defp parse_value(value, :bool, _) when is_boolean(value), do: value
  defp parse_value(value, :utf8, _) when is_binary(value), do: value
  defp parse_value(value, dtype, _) when is_integer(value) and dtype in @integers, do: value
  defp parse_value(value, {:decimal, _, _}, _) when is_integer(value), do: value

  defp parse_value(value, {kind, _}, _)
       when is_integer(value) and kind in [:date, :time, :duration],
       do: value

  defp parse_value(value, {:timestamp, _, _}, _) when is_integer(value), do: value
  defp parse_value(_, _, path), do: fail(:invalid_value, path)
end
