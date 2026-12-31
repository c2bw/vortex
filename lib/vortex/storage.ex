defmodule Vortex.Storage do
  @moduledoc """
  A scoped client for positional HTTP and S3-compatible Vortex files.

  The `:s3` backend is a preview: it is tested with an emulator and a self-hosted server, but not
  yet with Amazon S3 or Cloudflare R2.

  Each read is pinned to a strong ETag or an object version obtained when the
  file is opened. Range responses must match the requested interval and object
  identity. Redirects and whole-object fallbacks are disabled. Configure the
  endpoint from trusted deployment configuration.
  """

  alias Vortex.{Array, Error, Native, Options, Request}

  @enforce_keys [:reference, :backend]
  defstruct @enforce_keys ++ [session: nil, staging_dir: nil]

  @opaque t :: %__MODULE__{
            reference: reference(),
            backend: :http | :s3,
            session: Vortex.Session.t() | nil,
            staging_dir: Path.t() | nil
          }

  @doc """
  Opens a client. Supply an explicit `:endpoint` and choose `:http` or
  `:s3` (which also needs `:bucket` and `:region`). S3 credentials may be
  passed as `{access_key_id, secret_access_key}` or
  `{access_key_id, secret_access_key, session_token}`. The default reads
  standard AWS environment variables once per client. Replace credentials that expire
  with `update_credentials/2`.

  The `:http` backend sends `:headers`, a list of `{name, value}` pairs such as
  `{"authorization", "Bearer ..."}`, with every request. Names that the client controls
  (`host`, `range`, `if-*`, `accept-encoding`, `connection` and body headers) are refused.

  Use `:allow_http` for local test servers, `:cache_bytes` to set the
  per-client range cache capacity, and `:staging_dir` to set the directory
  used for local S3 upload staging (default: system temporary directory).
  Pass `:session` to apply a `Vortex.Session` to every open, write, list, delete and
  reconcile made through this client.
  """
  @spec new(keyword()) :: {:ok, t()} | {:error, Error.t()}
  def new(opts) do
    opts =
      Options.validate!(opts,
        endpoint: nil,
        backend: :http,
        bucket: nil,
        region: nil,
        credentials: :env,
        allow_http: false,
        request_timeout: 15_000,
        cache_bytes: 8 * 1024 * 1024,
        staging_dir: nil,
        session: nil,
        headers: []
      )

    headers = headers!(opts[:headers], opts[:backend])
    session = Vortex.Session.validate!(opts[:session])

    endpoint = required_string!(opts, :endpoint)
    timeout = Options.uint!(opts[:request_timeout], :request_timeout, 1, 120_000)
    cache_bytes = Options.uint!(opts[:cache_bytes], :cache_bytes, 0, 256 * 1024 * 1024)
    staging_dir = optional_dir!(opts[:staging_dir])
    if !is_boolean(opts[:allow_http]), do: raise(ArgumentError, "allow_http must be boolean")

    with :ok <- Vortex.Session.check(session),
         {:ok, config} <- config(opts),
         {:ok, reference} <-
           Error.translate(
             Native.storage_new(
               endpoint,
               opts[:allow_http],
               timeout,
               cache_bytes,
               config,
               headers
             ),
             :storage_new
           ) do
      {:ok,
       %__MODULE__{
         reference: reference,
         backend: opts[:backend],
         session: session,
         staging_dir: staging_dir
       }}
    end
  end

  @doc "Opens a client or raises a typed error. See `new/1`."
  @spec new!(keyword()) :: t()
  def new!(opts), do: Error.unwrap!(new(opts))

  @doc "Configures Cloudflare R2 using an explicit account ID and bucket."
  @spec r2(String.t(), String.t(), keyword()) :: {:ok, t()} | {:error, Error.t()}
  def r2(account, bucket, opts \\ []) when is_binary(account) and is_binary(bucket) do
    if !Regex.match?(~r/\A[0-9a-f]{32}\z/, account) do
      raise ArgumentError, "expected a lowercase hexadecimal R2 account ID"
    end

    settings = [
      endpoint: "https://#{account}.r2.cloudflarestorage.com",
      backend: :s3,
      region: "auto",
      bucket: bucket
    ]

    new(Keyword.merge(settings, opts))
  end

  @doc "Configures Cloudflare R2 or raises a typed error. See `r2/3`."
  @spec r2!(String.t(), String.t(), keyword()) :: t()
  def r2!(account, bucket, opts \\ []), do: Error.unwrap!(r2(account, bucket, opts))

  @doc """
  Replaces the credentials of an S3 client, in the forms that `new/1` accepts.

  Every request signed from now on uses them, including those of files that are already open
  and of uploads in progress. Call it from the process that renews temporary credentials,
  before the old ones expire:

      def handle_info(:renew, state) do
        {credentials, renew_in} = MyApp.STS.assume_role()
        :ok = Vortex.Storage.update_credentials(state.client, credentials)
        Process.send_after(self(), :renew, renew_in)
        {:noreply, state}
      end
  """
  @spec update_credentials(
          t(),
          :env | {String.t(), String.t()} | {String.t(), String.t(), String.t() | nil}
        ) :: :ok | {:error, Error.t()}
  def update_credentials(%__MODULE__{reference: reference}, credentials) do
    with {:ok, credentials} <- checked_credentials(credentials, :update_credentials),
         {:ok, :ok} <-
           Error.translate(
             Native.storage_credentials(reference, credentials),
             :update_credentials
           ) do
      :ok
    end
  end

  @doc "Builds an explicit object source or destination."
  @spec object(t(), String.t()) :: {:object, t(), String.t()}
  def object(%__MODULE__{} = client, key) when is_binary(key), do: {:object, client, key}

  @doc """
  Lists the objects whose keys start with a prefix, in key order, with their sizes in bytes.

      Vortex.Storage.list(client, "events/2026/")
      #=> {:ok, [%{key: "events/2026/a.vortex", bytes: 1_024}]}

  An empty prefix lists the whole bucket. More than `:max_objects` (100,000) give
  `:resource_limit`, and a missing bucket gives `:not_found`. Also takes `:timeout`. Only the
  `:s3` backend can list. To query the files, give `object(client, prefix)` to
  `Vortex.Dataset.open/2`.

  Keys are returned exactly as the server has them. Some keys that other programs create can be
  listed but not used here, since they have an empty, `.` or `..` part between slashes, such as
  `a//b.vortex`, or a control character. Opening, writing or deleting those gives `:io`, with
  the reason in the message.
  """
  @spec list(t(), String.t(), keyword()) ::
          {:ok, [%{key: String.t(), bytes: non_neg_integer()}]} | {:error, Error.t()}
  def list(%__MODULE__{reference: reference} = client, prefix \\ "", opts \\ [])
      when is_binary(prefix) do
    opts = Options.request!(opts, max_objects: 100_000)
    most = Options.uint!(opts[:max_objects], :max_objects, 1, 2_000_000)
    submit = &Native.storage_list(reference, prefix, most, &1, &2)

    Vortex.Telemetry.with_storage(client, :list, fn ->
      with {:ok, objects} <-
             Request.call(:list, opts[:timeout], submit, :timeout, client.session)
             |> missing_bucket()
             |> Error.at(prefix),
           do: {:ok, Enum.map(objects, fn {key, bytes} -> %{key: key, bytes: bytes} end)}
    end)
  end

  @doc "Lists objects or raises a typed error. See `list/3`."
  @spec list!(t(), String.t(), keyword()) :: [%{key: String.t(), bytes: non_neg_integer()}]
  def list!(client, prefix \\ "", opts \\ []), do: Error.unwrap!(list(client, prefix, opts))

  @doc """
  Deletes one object.

      :ok = Vortex.Storage.delete(client, "events/2026/a.vortex")

  To delete several, list them first:

      for %{key: key} <- Vortex.Storage.list!(client, "events/2025/") do
        :ok = Vortex.Storage.delete(client, key)
      end

  An object that does not exist also gives `:ok`, so calling this again is safe. Do that after a
  `:timeout` or `:io` error, when the object may or may not be gone. Takes `:timeout`. Only the
  `:s3` backend can delete.

  A missing bucket gives `:not_found`, and credentials that may not delete give
  `:permission_denied`. An invalid key, such as an empty one or one that ends with `/`, gives
  `:io` without a request to the server: a key never stands for a folder, a prefix or the bucket.

  ## Open files

  A file that is open when its object is deleted stays open, but reading it gives
  `:source_changed`. Ranges that another client has cached can still be read there. In a bucket
  with versioning, an open file keeps reading its version.

  ## Versioned buckets

  A bucket with versioning normally keeps the object as an older version behind a delete marker.
  It can no longer be opened or listed here, but it still takes up space and can be restored.
  This function does not remove versions; a lifecycle rule of the bucket can.
  """
  @spec delete(t(), String.t(), keyword()) :: :ok | {:error, Error.t()}
  def delete(%__MODULE__{reference: reference} = client, key, opts \\ []) when is_binary(key) do
    timeout = Options.request!(opts)[:timeout]
    submit = &Native.storage_delete(reference, key, &1, &2)

    Vortex.Telemetry.with_storage(client, :delete, fn ->
      with {:ok, :ok} <-
             Request.call(:delete, timeout, submit, :timeout, client.session)
             |> missing_bucket()
             |> Error.at(key),
           do: :ok
    end)
  end

  @doc "Deletes one object or raises a typed error. See `delete/3`."
  @spec delete!(t(), String.t(), keyword()) :: :ok
  def delete!(client, key, opts \\ []), do: Error.unwrap!(delete(client, key, opts))

  @doc "Closes the client to new operations. Open files retain their existing leases."
  @spec close(t()) :: :ok | {:error, Error.t()}
  def close(%__MODULE__{reference: reference}) do
    case Native.storage_close(reference) do
      {:ok, :ok} -> :ok
      error -> Error.translate(error, :storage_close)
    end
  end

  @doc "Returns request, cache and multipart cleanup counters for the client."
  @spec stats(t()) :: {:ok, map()} | {:error, Error.t()}
  def stats(%__MODULE__{reference: reference}) do
    with {:ok, {requests, bytes, cache_hits, pending, failures}} <-
           Error.translate(Native.storage_stats(reference), :storage_stats) do
      {:ok,
       %{
         requests: requests,
         bytes_fetched: bytes,
         cache_hits: cache_hits,
         pending_multipart_uploads: pending,
         multipart_cleanup_failures: failures
       }}
    end
  end

  @doc """
  Publishes a Vortex array to S3 using disk staging and bounded upload buffers.

  Writes are create-only unless `:overwrite` is true. The encoded object is
  uploaded in parts above `:multipart_threshold` (64 MiB by default).
  `:part_size` defaults to 8 MiB and accepts 5 to 64 MiB. `:upload_concurrency`
  is the most parts of this upload that are sent at once, 1 to 16. It defaults
  to 4, or to fewer if 4 parts exceed 64 MiB. Pass `:staging_dir` to override
  the client's staging directory and `:max_staging_bytes` to cap local staging
  disk usage.

  On success, returns `%{rows, bytes, write_id, staged_bytes, upload_buffer_bytes}`
  separating peak local disk staging from peak upload RAM buffer size, which
  counts all parts that can be in memory at once.

  On `:commit_unknown`, the error includes a `:write_id` in its details.
  Pass that ID to `reconcile/4` before deciding whether to retry.
  """
  @spec write(t(), String.t(), Array.t(), keyword()) :: {:ok, map()} | {:error, Error.t()}
  def write(%__MODULE__{reference: reference} = client, key, %Array{} = array, opts \\ [])
      when is_binary(key) do
    {policy_opts, opts} = Keyword.split(opts, Vortex.Writer.policy_keys())
    {timeout, settings} = write_options!(opts, client.staging_dir)

    case Vortex.Writer.policy(policy_opts) do
      {:ok, policy} ->
        Vortex.Telemetry.with_storage(client, :write, fn ->
          publish(
            client,
            timeout,
            settings,
            &Native.storage_write(
              reference,
              key,
              array.reference,
              {settings, policy},
              &1,
              &2
            )
          )
          |> Error.at(key)
        end)

      {:error, code} ->
        {:error, Error.new(code, :write)}
    end
  end

  @doc """
  Publishes an enumerable of native arrays. The producer is consumed with the
  local writer's backpressure. Publication starts after the Vortex footer has
  been written to a private temporary file in `:staging_dir`. Accepts the upload
  options from `write/4` and the schema and encoding options from
  `Vortex.Writer.write_stream/3`.
  """
  @spec write_stream(t(), String.t(), Enumerable.t(), keyword()) ::
          {:ok, map()} | {:error, Error.t()}
  def write_stream(%__MODULE__{} = client, key, batches, opts \\ [])
      when is_binary(key) do
    {local, upload} =
      Keyword.split(opts, [:schema, :max_batch_bytes | Vortex.Writer.policy_keys()])

    with {:ok, staged} <- stage(client, key, upload) do
      try do
        opts = local ++ [timeout: staged.timeout, durability: :none, session: client.session]

        with {:ok, summary} <- Vortex.Writer.write_stream(staged.path, batches, opts),
             do:
               Vortex.Telemetry.with_storage(client, :write, fn ->
                 publish_stage(staged, summary)
               end)
      after
        close_stage(staged)
      end
    end
  end

  @doc false
  # Reserves a local file for an object, which `publish_stage/2` uploads once it is written.
  def stage(%__MODULE__{reference: reference} = client, key, opts) do
    {timeout, settings} = write_options!(opts, client.staging_dir)

    with {:ok, {stage, path}} <-
           Native.storage_stage(reference, key, elem(settings, 4)) |> Error.translate(:write) do
      {:ok,
       %{client: client, key: key, stage: stage, path: path, settings: settings, timeout: timeout}}
    end
  end

  @doc false
  def close_stage(%{stage: stage}), do: Native.storage_stage_close(stage)

  @doc false
  # Whether `publish_stage/2` sends a file of `bytes` with a single request.
  def single_request?(%{settings: {_, threshold, _, _, _, _, _}}, bytes), do: bytes <= threshold

  @doc false
  def publish_stage(%{client: client, key: key} = staged, %{rows: rows, bytes: bytes}) do
    max_staging_bytes = elem(staged.settings, 5)
    file = {staged.stage, {rows, bytes}}

    if is_integer(max_staging_bytes) and bytes > max_staging_bytes do
      {:error, Error.new(:resource_limit, :write)}
    else
      submit =
        &Native.storage_publish_stage(client.reference, key, file, staged.settings, &1, &2)

      client |> publish(staged.timeout, staged.settings, submit) |> Error.at(key)
    end
  end

  @doc """
  Removes orphaned Vortex staging directories inside `dir` that are not owned by
  any live upload in this VM. Unrelated files and directories in `dir` are never
  touched.
  """
  @spec cleanup_staging(Path.t()) ::
          {:ok, %{removed: non_neg_integer(), bytes_reclaimed: non_neg_integer()}}
          | {:error, Error.t()}
  def cleanup_staging(dir) when is_binary(dir) do
    dir = Options.path!(dir)

    with {:ok, {removed, bytes}} <-
           Error.translate(Native.storage_cleanup_staging(dir), :cleanup_staging) do
      {:ok, %{removed: removed, bytes_reclaimed: bytes}}
    end
  end

  @doc """
  Checks whether the current object bears the given write ID.

  Returns `{:ok, {:committed, byte_size}}` or `{:ok, :unconfirmed}`.
  An absent object or a different write ID gives `:unconfirmed`, since
  the attempted object may have been replaced or deleted.
  """
  @spec reconcile(t(), String.t(), String.t(), keyword()) ::
          {:ok, {:committed, non_neg_integer()} | :unconfirmed} | {:error, Error.t()}
  def reconcile(%__MODULE__{reference: reference} = client, key, write_id, opts \\ [])
      when is_binary(key) and is_binary(write_id) do
    timeout = Options.request!(opts)[:timeout]

    Vortex.Telemetry.with_storage(client, :reconcile, fn ->
      case Request.call(
             :reconcile,
             timeout,
             &Native.storage_reconcile(reference, key, write_id, &1, &2),
             :timeout,
             client.session
           ) do
        {:ok, nil} -> {:ok, :unconfirmed}
        {:ok, size} -> {:ok, {:committed, size}}
        error -> error
      end
    end)
  end

  defp write_options!(opts, default_staging_dir) do
    opts =
      Options.request!(opts,
        overwrite: false,
        multipart_threshold: 64 * 1024 * 1024,
        part_size: 8 * 1024 * 1024,
        upload_concurrency: nil,
        staging_dir: default_staging_dir,
        max_staging_bytes: nil
      )

    overwrite = opts[:overwrite]
    if !is_boolean(overwrite), do: raise(ArgumentError, "overwrite must be boolean")

    threshold =
      Options.uint!(opts[:multipart_threshold], :multipart_threshold, 0, 64 * 1024 * 1024)

    part_size = Options.uint!(opts[:part_size], :part_size, 5 * 1024 * 1024, 64 * 1024 * 1024)

    # Without the option, an upload takes no more memory than a single request can.
    concurrency = opts[:upload_concurrency] || min(4, div(64 * 1024 * 1024, part_size))
    Options.uint!(concurrency, :upload_concurrency, 1, 16)
    staging_dir = optional_dir!(opts[:staging_dir])

    max_staging_bytes =
      case opts[:max_staging_bytes] do
        nil -> nil
        value -> Options.uint!(value, :max_staging_bytes, 1)
      end

    write_id = Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)

    {opts[:timeout],
     {overwrite, threshold, part_size, write_id, staging_dir, max_staging_bytes, concurrency}}
  end

  # The most bytes of an upload that are in memory at once.
  defp upload_bytes({_, threshold, _, _, _, _, _}, bytes) when bytes <= threshold, do: bytes
  defp upload_bytes({_, _, part_size, _, _, _, parts}, bytes), do: min(bytes, part_size * parts)

  defp publish(client, timeout, settings, submit) do
    %__MODULE__{session: session, backend: backend} = client
    started = System.monotonic_time()
    write_id = elem(settings, 3)

    result =
      case Request.call(:write, timeout, submit, :commit_unknown, session) do
        {:ok, {rows, bytes}} ->
          {:ok,
           %{
             rows: rows,
             bytes: bytes,
             write_id: write_id,
             staged_bytes: bytes,
             upload_buffer_bytes: upload_bytes(settings, bytes)
           }}

        {:error, %Error{code: :commit_unknown} = error} ->
          {:error, %{error | details: %{write_id: write_id}}}

        error ->
          missing_bucket(error)
      end

    Vortex.Telemetry.writer_outcome(backend, started, result)
    result
  end

  # Neither listing, writing nor deleting needs an object to exist.
  defp missing_bucket({:error, %Error{code: :not_found}} = error),
    do: Error.with_hint(error, "the bucket does not exist")

  defp missing_bucket(result), do: result

  defp optional_dir!(nil), do: nil
  defp optional_dir!(dir), do: Options.path!(dir)

  defp config(opts) do
    case opts[:backend] do
      :http ->
        {:ok, nil}

      :s3 ->
        bucket = required_string!(opts, :bucket)
        region = required_string!(opts, :region)

        with {:ok, {key, secret, token}} <-
               checked_credentials(opts[:credentials], :storage_new) do
          {:ok, {bucket, region, key, secret, token}}
        end

      _ ->
        raise ArgumentError, "backend must be :http or :s3"
    end
  end

  defp checked_credentials(credentials, operation) do
    case credentials(credentials) do
      {key, secret, token}
      when is_binary(key) and byte_size(key) > 0 and is_binary(secret) and
             byte_size(secret) > 0 and (is_nil(token) or is_binary(token)) ->
        {:ok, {key, secret, token}}

      _ ->
        {:error, Error.new(:permission_denied, operation)}
    end
  end

  @reserved_headers ~w(host range connection accept-encoding content-length content-type
                       content-encoding transfer-encoding te upgrade expect)

  defp headers!([], _backend), do: []

  defp headers!(headers, :http) when is_list(headers) and length(headers) <= 64 do
    Enum.each(headers, fn
      {name, value} when is_binary(name) and is_binary(value) ->
        lower = String.downcase(name, :ascii)

        cond do
          not (name =~ ~r/\A[!#$%&'*+.^_`|~0-9A-Za-z-]{1,256}\z/) ->
            raise ArgumentError, "invalid header name"

          lower in @reserved_headers or String.starts_with?(lower, "if-") ->
            raise ArgumentError, "the client controls the #{lower} header"

          byte_size(value) > 8192 or not (value =~ ~r/\A[\t\x20-\x7e]*\z/) ->
            raise ArgumentError, "invalid value for the #{lower} header"

          true ->
            :ok
        end

      _ ->
        raise ArgumentError, "headers must be {name, value} pairs of binaries"
    end)

    headers
  end

  defp headers!(headers, :http) when not is_list(headers),
    do: raise(ArgumentError, "headers must be a list of {name, value} pairs")

  defp headers!(_headers, :http), do: raise(ArgumentError, "at most 64 headers are allowed")

  defp headers!(_headers, _backend),
    do: raise(ArgumentError, "only the :http backend sends custom headers")

  defp credentials(:env),
    do:
      {System.get_env("AWS_ACCESS_KEY_ID"), System.get_env("AWS_SECRET_ACCESS_KEY"),
       System.get_env("AWS_SESSION_TOKEN")}

  defp credentials({key, secret}), do: {key, secret, nil}
  defp credentials(credentials), do: credentials

  defp required_string!(opts, name) do
    case opts[name] do
      value when is_binary(value) and byte_size(value) in 1..8192 -> value
      _ -> raise ArgumentError, "#{name} must be a nonempty binary"
    end
  end
end

defimpl Inspect, for: Vortex.Storage do
  def inspect(%{backend: backend}, _opts), do: "#Vortex.Storage<#{backend}>"
end
