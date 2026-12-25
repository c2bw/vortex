defmodule Vortex.Options do
  @moduledoc false

  @default_limits [max_rows: 1_000_000, max_bytes: 64 * 1024 * 1024]
  @max_uint64 18_446_744_073_709_551_615

  def validate!([], defaults), do: defaults

  def validate!(options, defaults) do
    validated = Keyword.validate!(options, defaults)
    check_no_duplicates!(options)
    validated
  end

  defp check_no_duplicates!([_]), do: :ok
  defp check_no_duplicates!([{k1, _}, {k2, _}]) when k1 != k2, do: :ok

  defp check_no_duplicates!([{k1, _}, {k2, _}, {k3, _}])
       when k1 != k2 and k1 != k3 and k2 != k3,
       do: :ok

  defp check_no_duplicates!([{_, _}, {_, _}]), do: duplicate!()
  defp check_no_duplicates!([{_, _}, {_, _}, {_, _}]), do: duplicate!()

  defp check_no_duplicates!(options) do
    Enum.reduce(options, MapSet.new(), fn {key, _}, seen ->
      if MapSet.member?(seen, key), do: duplicate!(), else: MapSet.put(seen, key)
    end)

    :ok
  end

  defp duplicate!, do: raise(ArgumentError, "duplicate options are not allowed")

  def request!(options, defaults \\ [])
  def request!([], []), do: [timeout: 30_000]

  def request!([timeout: t], []) when is_integer(t) and t >= 1 and t <= 3_600_000,
    do: [timeout: t]

  def request!(options, defaults) do
    options = validate!(options, [{:timeout, 30_000} | defaults])
    uint!(options[:timeout], :timeout, 1, 3_600_000)
    options
  end

  def limits!(options, additional \\ [])
  def limits!([], []), do: {{1_000_000, 64 * 1024 * 1024}, @default_limits}

  def limits!([], additional),
    do: {{1_000_000, 64 * 1024 * 1024}, @default_limits ++ additional}

  def limits!(options, additional) do
    options = validate!(options, @default_limits ++ additional)

    limits = {
      uint!(options[:max_rows], :max_rows),
      uint!(options[:max_bytes], :max_bytes)
    }

    {limits, options}
  end

  def uint!(value, name, min \\ 0, max \\ @max_uint64)

  def uint!(value, _name, min, max) when is_integer(value) and value >= min and value <= max,
    do: value

  def uint!(_value, name, min, max) do
    raise ArgumentError, "#{name} must be an integer between #{min} and #{max}"
  end

  # Column names are strings; atoms are accepted for convenience.
  def name!(name) when is_binary(name), do: name
  def name!(name) when is_atom(name) and name not in [nil, true, false], do: Atom.to_string(name)

  def name!(name),
    do: raise(ArgumentError, "expected a column name as a string or an atom, got: #{type(name)}")

  defp type(value) when is_struct(value), do: "a #{Kernel.inspect(value.__struct__)} struct"
  defp type(value) when is_list(value), do: "a list"
  defp type(value) when is_map(value), do: "a map"
  defp type(value) when is_number(value), do: "a number"
  defp type(_value), do: "another term"

  def path!(path) when is_binary(path) do
    if byte_size(path) in 1..4096 and String.valid?(path) and
         :binary.match(path, <<0>>) == :nomatch do
      path
    else
      raise ArgumentError, "expected a nonempty UTF-8 path without NUL bytes"
    end
  end
end
