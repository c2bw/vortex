defmodule Vortex.IPC do
  @moduledoc """
  Vortex-native IPC streams, using the upstream `vortex-ipc` message protocol of the pinned
  engine (0.97.0): one DType message followed by one Array message per batch, with no end
  marker. Arrays keep their Vortex encodings on the wire.

  This is a different format from Arrow IPC (`Vortex.Arrow`) and from Vortex files. Python
  `vortex-data` exchanges the same messages through `vortex.serde.encode_ipc_array_buffers`
  and `decode_ipc_array`.

  Decoding accepts input split at any byte boundary. A message that declares more than
  `:max_message_bytes` (default 64 MiB) is rejected before its bytes are buffered, and the
  end of input inside a message, or before the DType message, is `:invalid_format`.
  """

  import Bitwise
  alias Vortex.{Array, Error, Native, Options, Scan}

  @chunk_bytes 1024 * 1024
  @max_eager_batches 65_536

  @doc """
  Decodes a complete stream into one array within `:max_rows` and `:max_bytes`. Input is a
  binary or an enumerable of binaries.
  """
  @spec from_stream(binary() | Enumerable.t(), keyword()) ::
          {:ok, Array.t()} | {:error, Error.t()}
  def from_stream(input, opts \\ []) do
    {limits, opts} = Options.limits!(opts, max_message_bytes: 64 * 1024 * 1024)
    {max_rows, max_bytes} = limits

    with {:ok, decoder} <- open(opts) do
      result =
        input
        |> chunks()
        |> Enum.reduce_while({[], 0, 0, 0}, fn bytes, {reversed, rows, size, count} ->
          case feed(decoder, bytes) do
            {:ok, arrays} ->
              rows = Enum.reduce(arrays, rows, &(Array.length(&1) + &2))
              size = Enum.reduce(arrays, size, &(Array.nbytes(&1) + &2))
              count = count + length(arrays)

              if rows > max_rows or size > max_bytes or count > @max_eager_batches do
                {:halt, {:error, Error.new(:resource_limit, :from_stream)}}
              else
                {:cont, {Enum.reverse(arrays, reversed), rows, size, count}}
              end

            error ->
              {:halt, error}
          end
        end)

      with {reversed, _, _, _} <- result,
           {:ok, schema} <- finish(decoder) do
        references = reversed |> Enum.reverse() |> Enum.map(& &1.reference)

        Native.array_concat(schema.reference, references, limits)
        |> Array.from_native(:from_stream)
      end
    end
  end

  @doc "Decodes a complete stream or raises a typed error."
  @spec from_stream!(binary() | Enumerable.t(), keyword()) :: Array.t()
  def from_stream!(input, opts \\ []), do: Error.unwrap!(from_stream(input, opts))

  @doc """
  Lazily decodes a stream into one array per batch. Halting the consumer early releases
  the decoder without reading the rest of the input.
  """
  @spec stream_from!(binary() | Enumerable.t(), keyword()) :: Enumerable.t()
  def stream_from!(input, opts \\ []) do
    opts = Options.validate!(opts, max_message_bytes: 64 * 1024 * 1024)

    Stream.transform(
      chunks(input),
      fn -> Error.unwrap!(open(opts)) end,
      fn bytes, decoder -> {Error.unwrap!(feed(decoder, bytes)), decoder} end,
      fn decoder ->
        Error.unwrap!(finish(decoder))
        {[], decoder}
      end,
      fn _decoder -> :ok end
    )
  end

  @doc """
  Encodes an array or a scan as a stream of binaries: the DType message first, then one
  Array message per batch. Concatenated, they form one stream. For a scan, `:batch_size`,
  `:max_bytes` and `:timeout` apply to each batch read.
  """
  @spec to_stream!(Array.t() | Scan.t(), keyword()) :: Enumerable.t()
  def to_stream!(source, opts \\ []) do
    opts = Options.validate!(opts, batch_size: 8192, max_bytes: 64 * 1024 * 1024, timeout: 30_000)

    {dtype, batches} =
      case source do
        %Array{} = array ->
          {fn -> Native.vortex_ipc_encode_dtype(array.reference, nil) end, [array]}

        %Scan{} = plan ->
          dtype = fn ->
            with {:ok, compiled} <- Scan.compile(plan, opts[:timeout]),
                 do: Native.vortex_ipc_encode_dtype(nil, compiled)
          end

          {dtype, Vortex.stream!(plan, Keyword.take(opts, [:batch_size, :max_bytes, :timeout]))}
      end

    Stream.concat(
      Stream.map([:dtype], fn :dtype -> unwrap(dtype.()) end),
      Stream.map(batches, fn %Array{} = batch ->
        unwrap(Native.vortex_ipc_encode_array(batch.reference))
      end)
    )
  end

  defp unwrap(result), do: result |> Error.translate(:to_stream) |> Error.unwrap!()

  defp open(opts) do
    limit = Options.uint!(opts[:max_message_bytes], :max_message_bytes, 16, 1 <<< 30)
    Error.translate(Native.vortex_ipc_decoder_open(limit), :from_stream)
  end

  defp feed(decoder, bytes) do
    with {:ok, arrays} <-
           Error.translate(Native.vortex_ipc_decoder_feed(decoder, bytes), :from_stream) do
      {:ok, Enum.map(arrays, &Array.wrap/1)}
    end
  end

  defp finish(decoder) do
    with {:ok, schema} <-
           Error.translate(Native.vortex_ipc_decoder_finish(decoder), :from_stream),
         do: {:ok, Array.wrap(schema)}
  end

  defp chunks(input) when is_binary(input), do: chunks([input])

  defp chunks(input) do
    Stream.flat_map(input, fn
      bytes when is_binary(bytes) ->
        Stream.unfold(bytes, fn
          <<>> -> nil
          <<chunk::binary-size(@chunk_bytes), rest::binary>> -> {chunk, rest}
          bytes -> {bytes, <<>>}
        end)

      _ ->
        raise ArgumentError, "expected Vortex IPC bytes"
    end)
  end
end
