defmodule Vortex.Explorer do
  @moduledoc """
  Optional Explorer conversion through Apache Arrow IPC.

  Add Explorer to the consuming application's dependencies to use this
  adapter. DataFrame conversions allocate a complete IPC stream. Use
  `stream_dataframes!/2` for one DataFrame per scan batch.
  """

  alias Vortex.{Array, Arrow, DType, Error, Options, Scan}

  @frame Explorer.DataFrame

  @doc "Imports an Explorer frame. Arrow nullability and logical-type normalization follow the backend."
  @spec from_dataframe(term(), keyword()) :: {:ok, Array.t()} | {:error, Error.t()}
  def from_dataframe(frame, opts \\ []) do
    {_, opts} = Options.limits!(opts, strict: false)

    with :ok <- available(:from_dataframe),
         {:ok, bytes} <-
           apply(@frame, :dump_ipc_stream, [frame, []]) |> translate(:from_dataframe) do
      Arrow.from_ipc_stream(bytes, opts)
    end
  end

  @doc "Imports an Explorer frame or raises a typed error."
  @spec from_dataframe!(term(), keyword()) :: Array.t()
  def from_dataframe!(frame, opts \\ []), do: Error.unwrap!(from_dataframe(frame, opts))

  @doc "Converts one native array or a bounded eager scan to an Explorer frame."
  @spec to_dataframe(Array.t() | Scan.t(), keyword()) :: {:ok, term()} | {:error, Error.t()}
  def to_dataframe(source, opts \\ []) do
    {limits, opts} = Options.limits!(opts, strict: false, timeout: 30_000)

    with :ok <- available(:to_dataframe),
         {:ok, array} <- to_array(source, opts),
         :ok <- within_budget(array, limits),
         {:ok, frame} <- export(array, opts),
         :ok <- verify_schema(frame, array, opts) do
      {:ok, frame}
    end
  end

  @doc "Converts to an Explorer frame or raises a typed error."
  @spec to_dataframe!(Array.t() | Scan.t(), keyword()) :: term()
  def to_dataframe!(source, opts \\ []), do: Error.unwrap!(to_dataframe(source, opts))

  @doc "Lazily converts each scan batch to a separate DataFrame."
  @spec stream_dataframes!(Scan.t(), keyword()) :: Enumerable.t()
  def stream_dataframes!(%Scan{} = plan, opts \\ []) do
    {batch_size, opts} = Keyword.pop(opts, :batch_size, 8192)

    plan
    |> Vortex.stream!(
      batch_size: batch_size,
      max_bytes: Keyword.get(opts, :max_bytes, 64 * 1024 * 1024)
    )
    |> Stream.map(&Error.unwrap!(to_dataframe(&1, opts)))
  end

  defp to_array(%Array{} = array, _opts), do: {:ok, array}

  defp to_array(%Scan{} = plan, opts),
    do: Vortex.collect(plan, Keyword.take(opts, [:max_rows, :max_bytes, :timeout]))

  defp within_budget(array, {rows, bytes}) do
    if Array.length(array) <= rows and Array.nbytes(array) <= bytes do
      :ok
    else
      {:error, Error.new(:resource_limit, :to_dataframe)}
      |> Error.limited({rows, bytes}, Array.length(array))
    end
  end

  defp export(array, opts) do
    bytes = array |> Arrow.to_ipc_stream!(max_bytes: opts[:max_bytes]) |> Enum.into(<<>>)

    if byte_size(bytes) > opts[:max_bytes] do
      {:error, Error.new(:resource_limit, :to_dataframe)}
    else
      apply(@frame, :load_ipc_stream, [bytes, []]) |> translate(:to_dataframe)
    end
  rescue
    error in Error -> {:error, error}
  end

  defp verify_schema(_frame, _array, strict: false), do: :ok

  defp verify_schema(frame, array, opts) do
    if opts[:strict] == true do
      with {:ok, roundtrip} <- from_dataframe(frame, Keyword.take(opts, [:max_rows, :max_bytes])) do
        case DType.first_difference(Array.dtype(array), Array.dtype(roundtrip)) do
          nil ->
            :ok

          {path, reason} ->
            {:error, Error.new(:schema_mismatch, :to_dataframe, %{path: path, reason: reason})}
        end
      end
    else
      :ok
    end
  end

  defp available(operation) do
    if Code.ensure_loaded?(@frame),
      do: :ok,
      else:
        {:error,
         Error.new(:unsupported_operation, operation, %{
           hint: "add :explorer to your dependencies"
         })}
  end

  defp translate({:ok, _} = result, _operation), do: result

  defp translate({:error, _error}, operation),
    do: {:error, Error.new(:schema_mismatch, operation)}
end
