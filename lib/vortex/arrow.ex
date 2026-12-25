defmodule Vortex.Arrow do
  @moduledoc """
  Apache Arrow IPC interoperability. Arrow IPC streams and files have separate
  entry points and use a different wire format from Vortex files.

  Record batch buffers may be LZ4 frame or Zstd compressed, on input and on output
  (`:compression`). Decompressed sizes declared by a compressed message are bounded
  (256 MiB in total) before any buffer is allocated.

  IPC copies bytes across the BEAM boundary. The native bridge may share
  buffers internally. Import with `strict: true` to reject Arrow schemas
  which would change after conversion through Vortex.
  """

  alias Vortex.{Array, Error, Native, Options, Scan}

  @chunk_bytes 1024 * 1024
  @max_eager_batches 65_536

  @doc "Reads an Arrow IPC stream into a bounded native array."
  @spec from_ipc_stream(binary() | Enumerable.t(), keyword()) ::
          {:ok, Array.t()} | {:error, Error.t()}
  def from_ipc_stream(input, opts \\ []) do
    {limits, opts} = Options.limits!(opts, strict: false)
    {max_rows, max_bytes} = limits
    decoder = Native.ipc_decoder_open(strict!(opts))
    initial = {[], 0, 0, 0, 0}

    result =
      input
      |> chunks()
      |> Enum.reduce_while(initial, fn bytes, {reversed, rows, size, count, input_bytes} ->
        input_bytes = input_bytes + byte_size(bytes)

        if input_bytes > max_bytes do
          {:halt, {:error, Error.new(:resource_limit, :from_ipc_stream)}}
        else
          case decode(decoder, bytes) do
            {:ok, arrays} ->
              size = Enum.reduce(arrays, size, &(Array.nbytes(&1) + &2))
              rows = Enum.reduce(arrays, rows, &(Array.length(&1) + &2))
              count = count + length(arrays)

              if rows > max_rows or size > max_bytes or count > @max_eager_batches do
                {:halt, {:error, Error.new(:resource_limit, :from_ipc_stream)}}
              else
                references = Enum.map(arrays, & &1.reference)
                {:cont, {Enum.reverse(references, reversed), rows, size, count, input_bytes}}
              end

            error ->
              {:halt, error}
          end
        end
      end)

    case result do
      {references, _, _, _, _} ->
        with {:ok, schema} <-
               Error.translate(Native.ipc_decoder_finish(decoder), :from_ipc_stream) do
          Native.array_concat(schema, Enum.reverse(references), limits)
          |> Array.from_native(:from_ipc_stream)
        end

      error ->
        error
    end
  end

  @doc "Reads a bounded IPC stream or raises a typed error."
  @spec from_ipc_stream!(binary() | Enumerable.t(), keyword()) :: Array.t()
  def from_ipc_stream!(input, opts \\ []), do: Error.unwrap!(from_ipc_stream(input, opts))

  @doc "Lazily decodes Arrow IPC chunks, which may be split at arbitrary byte boundaries."
  @spec stream_from_ipc!(binary() | Enumerable.t(), keyword()) :: Enumerable.t()
  def stream_from_ipc!(input, opts \\ []) do
    opts = Options.validate!(opts, strict: false)
    strict = strict!(opts)

    Stream.transform(
      chunks(input),
      fn -> Native.ipc_decoder_open(strict) end,
      fn bytes, decoder -> {Error.unwrap!(decode(decoder, bytes)), decoder} end,
      fn decoder ->
        Error.unwrap!(Error.translate(Native.ipc_decoder_finish(decoder), :from_ipc_stream))
        {[], decoder}
      end,
      fn _decoder -> :ok end
    )
  end

  @doc """
  Streams Arrow IPC bytes from a native struct array or scan. Output includes
  a single schema and the end marker. The `:max_bytes` option caps each
  emitted chunk. For a scan, use `:batch_size` to tune each batch.
  `:compression` (`:none`, `:lz4` or `:zstd`) compresses record batch buffers.
  """
  @spec to_ipc_stream!(Array.t() | Scan.t(), keyword()) :: Enumerable.t()
  def to_ipc_stream!(source, opts \\ []) do
    opts =
      Options.validate!(opts,
        batch_size: 65_536,
        max_bytes: 64 * 1024 * 1024,
        timeout: 30_000,
        compression: :none
      )

    max_bytes = Options.uint!(opts[:max_bytes], :max_bytes, 1)
    compression = compression!(opts)

    {batches, open_encoder} =
      case source do
        %Array{} = array ->
          {[array],
           fn -> Native.ipc_encoder_open(array.reference, nil, max_bytes, compression) end}

        %Scan{} = plan ->
          stream_opts = [
            batch_size: opts[:batch_size],
            max_bytes: max_bytes,
            timeout: opts[:timeout],
            prefetch: 2
          ]

          batches = Vortex.stream!(plan, stream_opts)

          {batches,
           fn ->
             with {:ok, compiled} <- Scan.compile(plan, opts[:timeout]) do
               Native.ipc_encoder_open(nil, compiled, max_bytes, compression)
             end
           end}
      end

    Stream.transform(
      batches,
      fn -> open_encoder.() |> Error.translate(:to_ipc_stream) |> Error.unwrap!() end,
      fn batch, encoder ->
        bytes =
          Native.ipc_encoder_push(encoder, batch.reference)
          |> Error.translate(:to_ipc_stream)
          |> Error.unwrap!()

        {[bytes], encoder}
      end,
      fn encoder ->
        last =
          Native.ipc_encoder_finish(encoder)
          |> Error.translate(:to_ipc_stream)
          |> Error.unwrap!()

        {[last], encoder}
      end,
      fn _encoder -> :ok end
    )
  end

  @doc "Reads an Arrow IPC file within the configured row and byte limits."
  @spec read_ipc_file(Path.t(), keyword()) :: {:ok, Array.t()} | {:error, Error.t()}
  def read_ipc_file(path, opts \\ []) do
    path = Options.path!(path)
    {limits, opts} = Options.limits!(opts, strict: false)
    {_rows, max_bytes} = limits
    strict = strict!(opts)

    case File.open(path, [:read, :binary], fn device ->
           IO.binread(device, min(max_bytes, 1_073_741_824) + 1)
         end) do
      {:ok, bytes} when is_binary(bytes) ->
        Native.ipc_file_decode(bytes, strict, limits)
        |> Array.from_native(:read_ipc_file)
        |> Error.at(path)

      {:ok, :eof} ->
        {:error, Error.new(:invalid_format, :read_ipc_file, %{}, path)}

      {:error, :enoent} ->
        {:error, Error.new(:not_found, :read_ipc_file, %{}, path)}

      {:error, :eacces} ->
        {:error, Error.new(:permission_denied, :read_ipc_file, %{}, path)}

      _ ->
        {:error, Error.new(:io, :read_ipc_file, %{}, path)}
    end
  end

  @doc "Reads an Arrow IPC file or raises a typed error. See `read_ipc_file/2`."
  @spec read_ipc_file!(Path.t(), keyword()) :: Array.t()
  def read_ipc_file!(path, opts \\ []), do: Error.unwrap!(read_ipc_file(path, opts))

  @doc """
  Writes an Arrow IPC file. Existing destinations require `overwrite: true`.
  `:compression` is `:none` (default), `:lz4` or `:zstd`.
  """
  @spec write_ipc_file(Path.t(), Array.t(), keyword()) :: :ok | {:error, Error.t()}
  def write_ipc_file(path, %Array{} = array, opts \\ []) do
    path = Options.path!(path)

    opts =
      Options.validate!(opts,
        max_batch_bytes: 64 * 1024 * 1024,
        overwrite: false,
        compression: :none
      )

    max_bytes = Options.uint!(opts[:max_batch_bytes], :max_batch_bytes, 1)

    if !is_boolean(opts[:overwrite]), do: raise(ArgumentError, "overwrite must be boolean")

    case Native.ipc_file_write(
           array.reference,
           path,
           max_bytes,
           opts[:overwrite],
           compression!(opts)
         ) do
      {:ok, :ok} -> :ok
      error -> error |> Error.translate(:write_ipc_file) |> Error.at(path)
    end
  end

  @doc "Writes an Arrow IPC file or raises a typed error. See `write_ipc_file/3`."
  @spec write_ipc_file!(Path.t(), Array.t(), keyword()) :: :ok
  def write_ipc_file!(path, array, opts \\ []),
    do: Error.unwrap!(write_ipc_file(path, array, opts))

  defp decode(decoder, bytes) do
    with {:ok, arrays} <-
           Error.translate(Native.ipc_decoder_feed(decoder, bytes), :from_ipc_stream) do
      {:ok, Enum.map(arrays, &Array.wrap/1)}
    end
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
        raise ArgumentError, "expected Arrow IPC bytes"
    end)
  end

  defp compression!(opts) do
    case opts[:compression] do
      value when value in [:none, :lz4, :zstd] -> value
      _ -> raise ArgumentError, "compression must be :none, :lz4 or :zstd"
    end
  end

  defp strict!(opts) do
    value = opts[:strict]
    if !is_boolean(value), do: raise(ArgumentError, "strict must be boolean")
    value
  end
end
