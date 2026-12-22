defmodule Vortex.Error do
  @moduledoc """
  Typed errors returned by Vortex operations.

  Match on `:code`; the [error reference](errors.html) lists them. `:source` is the path or object key that could not be opened, read or
  written, when there is one; it is also part of the message. `:details` names the schema facts behind an error when they are known,
  never values from the data:

    * `%{field: name, row: index}` - the input column and row that does not fit its dtype;
    * `%{reason: :unknown_field, path: segments}` - a field path missing from the schema;
    * `%{reason: :dtype_mismatch, operator: op, left: dtype, right: dtype}` - operands of
      different dtypes;
    * `%{reason: :literal_mismatch, operator: op, dtype: dtype}` - a plain value that the
      operand's dtype cannot hold exactly;
    * `%{path: dotted_path, reason: text}` - the first difference between two schemas;
    * `%{limit: option, max_rows: n}` or `%{max_rows: n, max_bytes: n}` - the budget that a
      `:resource_limit` error ran into;
    * `%{remaining: paths}` - the files that a failed write with `:partition_by` left behind;
    * `%{hint: text}` - what to do about it, also part of the message.
  """

  defexception [:code, :operation, :message, :source, retryable: false, details: %{}]

  @type t :: %__MODULE__{
          code: atom(),
          operation: atom(),
          message: String.t(),
          source: String.t() | nil,
          retryable: boolean(),
          details: map()
        }

  @messages %{
    already_exists: "the destination already exists",
    arithmetic: "the arithmetic operation failed",
    busy: "the native runtime is at capacity",
    cancelled: "the operation was cancelled",
    closed: "the resource is closed",
    commit_unknown: "the destination may have been published",
    division_by_zero: "an integer divisor was zero",
    internal: "the native operation failed, perhaps on damaged data",
    invalid_cast: "the cast is not an exact conversion",
    invalid_expression: "the expression cannot be applied to this schema",
    invalid_format: "the data is not a readable Vortex file or array",
    io: "the storage operation failed",
    not_found: "the source does not exist",
    not_owner: "the resource belongs to another process",
    out_of_bounds: "the position is outside the array",
    overflow: "the value is outside the declared numeric type",
    permission_denied: "access to the source or destination was denied",
    resource_limit: "the operation exceeded its resource budget",
    schema_mismatch: "the data does not match the schema",
    source_changed: "the remote object changed during the read",
    timeout: "the operation exceeded its deadline",
    type_mismatch: "the operand data types are incompatible",
    unsupported_operation: "the native engine does not support this operation",
    unsupported_type: "the data type is not supported for this operation"
  }

  # A missing file means something else when writing.
  @destination_messages [:writer_open, :write_ipc_file]

  @doc false
  def codes, do: Map.keys(@messages)

  @doc false
  def new(code, operation, details \\ %{}, source \\ nil) do
    named = if source, do: ": #{inspect(source)}", else: ""

    %__MODULE__{
      code: code,
      operation: operation,
      message:
        "#{operation}: #{describe(code, operation)}#{named}#{explain(details)}#{hint(details)}",
      source: source,
      retryable: code in [:busy, :timeout],
      details: details
    }
  end

  defp describe(:not_found, operation) when operation in @destination_messages,
    do: "the destination folder does not exist"

  defp describe(code, _operation), do: Map.get(@messages, code, "the operation failed")

  defp hint(%{hint: hint}), do: "; " <> hint
  defp hint(_details), do: ""

  @doc false
  # Adds a hint to an error, keeping what it already explains.
  def with_hint({:error, %__MODULE__{} = error}, hint) do
    details = Map.put(error.details, :hint, hint)
    {:error, new(error.code, error.operation, details, error.source)}
  end

  def with_hint(result, _hint), do: result

  @doc false
  # Names the call that a caller made, when it is built on another.
  def during({:error, %__MODULE__{} = error}, operation),
    do: {:error, new(error.code, operation, error.details, error.source)}

  def during(result, _operation), do: result

  # Errors that say nothing about the file they came from.
  @elsewhere [:busy, :cancelled, :closed, :timeout, :resource_limit]

  @doc false
  # Names the path or object key behind an error, unless a narrower one is known. Telemetry
  # reports only the code, so the name stays out of it.
  def at({:error, %__MODULE__{source: nil, code: code} = error}, source)
      when is_binary(source) and code not in @elsewhere,
      do: {:error, new(code, error.operation, error.details, source)}

  def at(result, _source), do: result

  @doc false
  # Names the budget behind a `:resource_limit`. `rows` is the size of the result, or nil when
  # it is unknown, as after a filter.
  def limited(result, limits, rows \\ nil, hint \\ "raise the limit or read less")

  def limited({:error, %__MODULE__{code: :resource_limit} = error}, limits, rows, hint) do
    {max_rows, max_bytes} = limits

    details =
      cond do
        is_nil(rows) -> %{max_rows: max_rows, max_bytes: max_bytes}
        rows > max_rows -> %{limit: :max_rows, max_rows: max_rows}
        true -> %{limit: :max_bytes, max_bytes: max_bytes}
      end

    {:error, new(:resource_limit, error.operation, Map.put(details, :hint, hint), error.source)}
  end

  def limited(result, _limits, _rows, _hint), do: result

  @doc false
  def translate({:error, {code, nil, row}}, operation),
    do: {:error, new(code, operation, %{row: row})}

  def translate({:error, {code, field, row}}, operation),
    do: {:error, new(code, operation, %{field: field, row: row})}

  def translate({:error, {code, details}}, operation) when is_atom(code) and is_map(details),
    do: {:error, new(code, operation, details)}

  def translate({:error, :internal}, operation) do
    Vortex.Telemetry.panics(operation)
    {:error, new(:internal, operation)}
  end

  def translate({:error, :invalid_key}, operation) do
    hint = ~s(a key needs 1 to 4096 bytes, and no control character or empty, "." or ".." part)
    {:error, new(:io, operation, %{hint: hint})}
  end

  def translate({:error, code}, operation) when is_atom(code), do: {:error, new(code, operation)}
  def translate(result, _operation), do: result

  # Names the schema facts in the message. Values from the data are never included.
  defp explain(%{reason: :unknown_field, path: path}),
    do: " (no field #{path |> Enum.join(".") |> inspect()})"

  defp explain(%{reason: :dtype_mismatch, operator: :cast, left: left, right: right}),
    do: " (from #{inspect(left)} to #{inspect(right)})"

  defp explain(%{reason: :dtype_mismatch, operator: operator, left: left, right: right}),
    do: " (#{operator}: #{inspect(left)} and #{inspect(right)})"

  defp explain(%{reason: :literal_mismatch, operator: operator, dtype: dtype})
       when dtype in [:i8, :i16, :i32, :i64, :u8, :u16, :u32, :u64],
       do:
         " (#{operator}: a value does not fit #{inspect(dtype)}; " <>
           "cast the column to :f64 to use fractions)"

  defp explain(%{reason: :literal_mismatch, operator: operator, dtype: {kind, _}})
       when kind in [:date, :time] do
    example = if kind == :date, do: "~D[2026-12-31]", else: "~T[08:30:00]"
    " (#{operator}: a value does not fit a #{kind} column; write it as #{example})"
  end

  defp explain(%{reason: :literal_mismatch, operator: operator, dtype: {:timestamp, unit, zone}}) do
    example = if zone, do: "~U[2026-12-31 08:30:00Z]", else: "~N[2026-12-31 08:30:00]"

    " (#{operator}: a value does not fit #{inspect({:timestamp, unit, zone})}; " <>
      "write it as #{example}, or compare date(column) with a date)"
  end

  defp explain(%{reason: :literal_mismatch, operator: operator, dtype: dtype}),
    do: " (#{operator}: a value does not fit #{inspect(dtype)})"

  defp explain(%{limit: name} = details), do: " (over #{name}: #{details[name]})"

  defp explain(%{max_rows: rows, max_bytes: bytes}),
    do: " (over max_rows: #{rows} or max_bytes: #{bytes})"

  defp explain(%{path: "", reason: reason}) when is_binary(reason), do: " (#{reason})"

  defp explain(%{path: path, reason: reason}) when is_binary(path) and is_binary(reason),
    do: " (#{path}: #{reason})"

  defp explain(%{field: field, reason: reason}) when is_binary(reason),
    do: " (field #{inspect(field)}: #{reason})"

  defp explain(%{reason: reason}) when is_binary(reason), do: " (#{reason})"
  defp explain(%{field: field, row: row}), do: " (field #{inspect(field)}, row #{row})"
  defp explain(%{queued: true}), do: " (still queued at the deadline; nothing ran)"
  defp explain(%{row: row}), do: " (row #{row})"
  defp explain(_details), do: ""

  @doc false
  def unwrap!({:ok, value}), do: value
  def unwrap!({:error, %__MODULE__{} = error}), do: raise(error)
  def unwrap!(:ok), do: :ok
end
