defmodule Vortex.Writer do
  @moduledoc """
  An owner-bound writer for incremental, atomic publication to a local path.

  The writer stages bytes beside the destination. It publishes only after
  `finish/2` writes the footer and completes the requested durability checks.
  The default is create-only with file and parent directory synchronization.

  A `:commit_unknown` error means the destination may exist. Reopen it and
  reconcile its identity and contents before retrying.
  """

  alias Vortex.{Array, Error, Native, Options, Request}

  @default_batch_bytes 64 * 1024 * 1024
  @edition "core2026.08.3"
  @enforce_keys [:reference]
  defstruct @enforce_keys ++ [session: nil, edition: @edition]

  @opaque t :: %__MODULE__{
            reference: reference(),
            session: Vortex.Session.t() | nil,
            edition: String.t()
          }

  @doc """
  Returns the writer policies supported by this build.

      %{editions: ["core2025.05.0", ..., "core2026.08.3"],
        default_edition: "core2026.08.3",
        compression: [:default, :compact, :none]}

  The edition is an enforced guarantee: a file never contains an encoding outside its
  edition, so readers that support that edition can decode it. Compression presets and
  block sizes only influence layout and size within the edition's encodings:

    * `:default` - the upstream BtrBlocks cascade without heavyweight codecs;
    * `:compact` - additionally allows zstd and pco schemes where the edition permits;
    * `:none` - canonical encodings only.
  """
  @spec options() :: %{
          editions: [String.t()],
          default_edition: String.t(),
          compression: [atom()]
        }
  def options do
    case :persistent_term.get({__MODULE__, :writer_policies}, nil) do
      nil ->
        {editions, default, compression} = Native.writer_policies()
        policies = %{editions: editions, default_edition: default, compression: compression}
        :persistent_term.put({__MODULE__, :writer_policies}, policies)
        policies

      policies ->
        policies
    end
  end

  @policy_defaults [
    edition: @edition,
    compression: :default,
    chunk_rows: 8192,
    chunk_bytes: 1024 * 1024,
    column_compression: [],
    allow_unknown_extensions: false,
    metadata: []
  ]

  @doc false
  def policy_keys, do: Keyword.keys(@policy_defaults)

  @doc false
  # Validates writer policy options shared by local, binary and remote writes. Returns
  # `{:ok, settings}` or `{:error, :unsupported_operation}` for an edition or preset this
  # build does not provide.
  def policy(opts) do
    opts = Keyword.merge(@policy_defaults, opts)
    %{editions: editions, compression: presets} = options()
    rows = Options.uint!(opts[:chunk_rows], :chunk_rows, 1, 1_000_000)
    bytes = Options.uint!(opts[:chunk_bytes], :chunk_bytes, 1, 64 * 1024 * 1024)

    columns =
      case opts[:column_compression] do
        columns when is_list(columns) or is_map(columns) ->
          Enum.map(columns, fn
            {name, preset} when is_atom(preset) -> {Options.name!(name), preset}
            _ -> raise ArgumentError, ":column_compression maps field names to presets"
          end)

        _ ->
          raise ArgumentError, ":column_compression maps field names to presets"
      end

    metadata = metadata!(opts[:metadata])

    if !is_boolean(opts[:allow_unknown_extensions]),
      do: raise(ArgumentError, ":allow_unknown_extensions must be a boolean")

    cond do
      not is_binary(opts[:edition]) or opts[:edition] not in editions ->
        {:error, :unsupported_operation}

      opts[:compression] not in presets or Enum.any?(columns, &(elem(&1, 1) not in presets)) ->
        {:error, :unsupported_operation}

      true ->
        {:ok,
         {opts[:edition], opts[:compression], rows, bytes, columns,
          opts[:allow_unknown_extensions], metadata}}
    end
  end

  @max_metadata_bytes 16 * 1024 * 1024

  defp metadata!(metadata) when is_list(metadata) or is_map(metadata) do
    metadata =
      Enum.map(metadata, fn
        {key, value} when is_binary(value) -> {Options.name!(key), value}
        _ -> raise ArgumentError, ":metadata maps names to binaries; encode other values first"
      end)

    cond do
      length(metadata) > 16 ->
        raise ArgumentError, "a file holds at most 16 :metadata entries"

      Enum.uniq_by(metadata, &elem(&1, 0)) != metadata ->
        raise ArgumentError, "duplicate :metadata name"

      Enum.any?(metadata, fn {key, _} -> byte_size(key) not in 1..64 end) ->
        raise ArgumentError, "a :metadata name has 1 to 64 bytes"

      Enum.reduce(metadata, 0, fn {_, value}, sum -> sum + byte_size(value) end) >
          @max_metadata_bytes ->
        raise ArgumentError, ":metadata holds at most 16 MiB"

      true ->
        metadata
    end
  end

  defp metadata!(_metadata),
    do: raise(ArgumentError, ":metadata maps names to binaries; encode other values first")

  @doc """
  Opens a writer with a dtype or an ordered table schema.

  Options: `:edition`, `:compression`, `:column_compression` (a map or keyword of
  top-level field name to preset), `:chunk_rows` and `:chunk_bytes` (see `options/0`; blocks
  of long text hold fewer rows);
  `:allow_unknown_extensions` (default `false`) to write extension dtypes the edition does
  not list, such as custom logical types built with `Vortex.Array.from_storage/2`;
  `:metadata` (a map or keyword of names to binaries that `Vortex.metadata/2` reads back);
  `:overwrite` (default `false`); `:durability` (`:sync` or `:none`);
  `:max_batch_bytes`; and `:session`. An unsupported edition or preset, a schema the
  edition cannot represent, or a column override naming no field is rejected before any
  output is created.
  """
  @spec open(Path.t(), Vortex.DType.t() | Vortex.DType.fields(), keyword()) ::
          {:ok, t()} | {:error, Error.t()}
  def open(destination, dtype, opts \\ []) do
    path = Options.path!(destination)

    opts =
      Options.validate!(
        opts,
        @policy_defaults ++
          [
            overwrite: false,
            durability: :sync,
            max_batch_bytes: @default_batch_bytes,
            session: nil
          ]
      )

    session = Vortex.Session.validate!(opts[:session])

    if !is_boolean(opts[:overwrite]) or opts[:durability] not in [:sync, :none] do
      raise ArgumentError, "expected boolean overwrite and :sync or :none durability"
    end

    max_bytes = Options.uint!(opts[:max_batch_bytes], :max_batch_bytes, 1)
    dtype = if is_list(dtype), do: {:struct, dtype}, else: dtype
    dtype = Vortex.DType.normalize(dtype)

    with {:ok, policy} <- translate(policy(Keyword.take(opts, policy_keys())), :writer_open),
         :ok <- Vortex.Session.check(session),
         settings = {opts[:overwrite], opts[:durability] == :sync, max_bytes, policy},
         {:ok, reference} <-
           Native.writer_open(path, dtype, settings)
           |> Error.translate(:writer_open)
           |> Error.at(path)
           |> too_wide(dtype) do
      {:ok, %__MODULE__{reference: reference, session: session, edition: elem(policy, 0)}}
    end
  end

  @max_columns 10_000
  defp too_wide({:error, %Error{code: :resource_limit}} = error, {:struct, fields})
       when length(fields) > @max_columns,
       do: Error.with_hint(error, "a table to write may have 10,000 columns")

  defp too_wide(result, _dtype), do: result

  defp translate({:error, code}, operation), do: {:error, Error.new(code, operation)}
  defp translate(ok, _operation), do: ok

  @doc "Appends one native batch. The call returns when the writer accepts the batch."
  @spec append(t(), Array.t(), keyword()) :: :ok | {:error, Error.t()}
  def append(%__MODULE__{reference: reference} = writer, %Array{} = array, opts \\ []) do
    timeout = Options.request!(opts)[:timeout]

    case Request.call(
           :append,
           timeout,
           &Native.writer_append(reference, array.reference, &1, &2),
           :timeout,
           writer.session
         ) do
      {:ok, :ok} ->
        :ok

      {:error, %Error{code: :resource_limit}} = error ->
        Error.with_hint(error, "write smaller batches or raise :max_batch_bytes")

      error ->
        error
    end
  end

  @doc """
  Finalizes and publishes the file. Returns the row and byte counts.

  `:timeout` covers footer encoding, file synchronization, publication and parent
  directory synchronization. Each `append/3` has its own `:timeout`; `write_stream/3`
  applies its `:timeout` to every append and to the final finish separately.

  After a timeout or cancellation the writer's state decides the outcome:

    * not yet publishing: the staging file is discarded and the original error is
      returned with `details.published == false` (confirmed rollback);
    * publication completed: `{:ok, summary}` (confirmed publication);
    * publication still in flight: `:commit_unknown` with `details.state == :publishing`.
      Call `finish/2` again to observe the final state.

  A failed parent directory sync after a successful rename returns `:commit_unknown`
  with `details: %{published: true, durable: :unknown}`. The output is never removed.
  """
  @spec finish(t(), keyword()) :: {:ok, map()} | {:error, Error.t()}
  def finish(%__MODULE__{} = writer, opts \\ []) do
    track? = Vortex.Telemetry.writer_outcome_enabled?()
    started = if track?, do: System.monotonic_time()
    timeout = Options.request!(opts)[:timeout]
    result = do_finish(writer, timeout)
    if track?, do: Vortex.Telemetry.writer_outcome(:local, started, result)
    result
  end

  defp do_finish(%__MODULE__{reference: reference} = writer, timeout) do
    submit = &Native.writer_finish(reference, &1, &2)

    case Request.call(:finish, timeout, submit, :timeout, writer.session) do
      {:ok, {rows, bytes}} ->
        {:ok, %{rows: rows, bytes: bytes, edition: writer.edition}}

      {:error, %Error{code: code} = error} when code in [:timeout, :cancelled, :internal] ->
        resolve(writer, error)

      {:error, %Error{code: :commit_unknown}} ->
        {:error, Error.new(:commit_unknown, :finish, %{published: true, durable: :unknown})}

      error ->
        error
    end
  end

  defp resolve(%__MODULE__{reference: reference} = writer, error) do
    case Native.writer_state(reference) do
      {:ok, state} when state in [:aborted, :open, :working] ->
        {:error, %{error | details: Map.put(error.details, :published, false)}}

      {:ok, :committed} ->
        do_finish(writer, 1_000)

      {:ok, :durability_unknown} ->
        {:error, Error.new(:commit_unknown, :finish, %{published: true, durable: :unknown})}

      _ ->
        {:error, Error.new(:commit_unknown, :finish, %{state: :publishing})}
    end
  end

  @doc "Discards staging data. Published files are retained."
  @spec abort(t()) :: :ok | {:error, Error.t()}
  def abort(%__MODULE__{reference: reference}) do
    track? = Vortex.Telemetry.writer_outcome_enabled?()
    started = if track?, do: System.monotonic_time()
    was_open = track? and Native.writer_state(reference) == {:ok, :open}

    case Native.writer_abort(reference) do
      {:ok, :ok} ->
        if was_open, do: Vortex.Telemetry.writer_outcome(:local, started, :aborted)
        :ok

      error ->
        Error.translate(error, :abort)
    end
  end

  @doc """
  Publishes an enumerable of native arrays. The first batch determines the
  dtype unless a `:schema` is given. Empty enumerables require a schema.

  Pass `{:object, storage, key}` to publish to S3 using the upload options
  documented in `Vortex.Storage.write_stream/4`.
  """
  @spec write_stream(
          Path.t() | {:object, Vortex.Storage.t(), String.t()},
          Enumerable.t(),
          keyword()
        ) :: {:ok, map()} | {:error, Error.t()}
  def write_stream(destination, batches, opts \\ [])

  def write_stream({:object, %Vortex.Storage{} = storage, key}, batches, opts) do
    Vortex.Storage.write_stream(storage, key, batches, opts)
  end

  def write_stream(destination, batches, opts) do
    {schema, open_opts} = Keyword.pop(opts, :schema)
    {timeout, open_opts} = Keyword.pop(open_opts, :timeout, 30_000)
    # Validate before suspending the producer so invalid options never start enumeration.
    timeout = Options.uint!(timeout, :timeout, 1, 3_600_000)
    Options.path!(destination)

    if schema do
      write_batches(destination, schema, batches, open_opts, timeout)
      |> Error.at(destination)
    else
      step = fn
        %Array{} = first, :first ->
          {:suspend, first}

        _, :first ->
          {:halt, not_an_array()}

        batch, {:writer, writer} ->
          case append_batch(writer, batch, :ok, timeout) do
            {:cont, :ok} -> {:cont, {:writer, writer}}
            error -> error
          end
      end

      case Enumerable.reduce(batches, {:cont, :first}, step) do
        {:suspended, first, continuation} ->
          resume_batches(destination, first, continuation, open_opts, timeout)
          |> Error.at(destination)

        {:halted, {:error, _} = error} ->
          error

        _ ->
          details = %{reason: "there is no batch to take the types from", hint: "pass :schema"}
          {:error, Error.new(:schema_mismatch, :write_stream, details)}
      end
    end
  end

  @doc "Publishes batches or raises a typed error. See `write_stream/3`."
  @spec write_stream!(
          Path.t() | {:object, Vortex.Storage.t(), String.t()},
          Enumerable.t(),
          keyword()
        ) :: map()
  def write_stream!(destination, batches, opts \\ []),
    do: Error.unwrap!(write_stream(destination, batches, opts))

  defp write_batches(destination, schema, batches, opts, timeout) do
    with {:ok, writer} <- open(destination, schema, opts) do
      try do
        case Enum.reduce_while(batches, :ok, &append_batch(writer, &1, &2, timeout)) do
          :ok ->
            finish_or_abort(writer, timeout)

          error ->
            abort(writer)
            error
        end
      catch
        kind, reason ->
          abort(writer)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end
    end
  end

  defp resume_batches(destination, first, continuation, opts, timeout) do
    case open(destination, Array.dtype(first), opts) do
      {:ok, writer} ->
        try do
          case append(writer, first, timeout: timeout) do
            :ok ->
              case continuation.({:cont, {:writer, writer}}) do
                {:done, _} ->
                  finish_or_abort(writer, timeout)

                {:halted, {:writer, ^writer}} ->
                  finish_or_abort(writer, timeout)

                {:halted, error} ->
                  abort(writer)
                  error
              end

            error ->
              continuation.({:halt, nil})
              abort(writer)
              error
          end
        catch
          kind, reason ->
            abort(writer)
            :erlang.raise(kind, reason, __STACKTRACE__)
        end

      error ->
        continuation.({:halt, nil})
        error
    end
  end

  defp finish_or_abort(writer, timeout) do
    case finish(writer, timeout: timeout) do
      {:ok, _} = ok ->
        ok

      error ->
        abort(writer)
        error
    end
  end

  defp append_batch(writer, %Array{} = array, _acc, timeout) do
    case append(writer, array, timeout: timeout) do
      :ok -> {:cont, :ok}
      error -> {:halt, error}
    end
  end

  defp append_batch(_writer, _invalid, _acc, _timeout) do
    {:halt, not_an_array()}
  end

  defp not_an_array do
    details = %{
      reason: "a batch is not a Vortex.Array",
      hint: "Vortex.write/3 also accepts rows and columns"
    }

    {:error, Error.new(:schema_mismatch, :write_stream, details)}
  end
end
