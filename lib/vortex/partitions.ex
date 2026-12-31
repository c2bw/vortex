defmodule Vortex.Partitions do
  @moduledoc false
  # Writes one file per distinct value of some columns, in folders that `Vortex.Dataset` reads
  # back as columns. Every file stays open until the data ends, so rows may come in any order.
  # Raises errors, which `Vortex.write/3` returns.

  alias Vortex.{
    Array,
    Dataset,
    DType,
    Error,
    Expr,
    Native,
    Options,
    Request,
    Session,
    Storage,
    Telemetry,
    Writer
  }

  @enforce_keys [:destination, :name, :keys, :most, :opts, :timeout, :files]
  defstruct @enforce_keys

  def backend({:object, %Storage{} = client, _prefix}), do: client.backend
  def backend(_path), do: :local

  def write(destination, input, partition, opts) do
    partition =
      Options.validate!(partition,
        partition_by: nil,
        file_name: "part-0.vortex",
        max_partitions: 256
      )

    keys = Enum.map(List.wrap(partition[:partition_by]), &Options.name!/1)
    most = Options.uint!(partition[:max_partitions], :max_partitions, 1, 10_000)
    name = partition[:file_name]
    if keys == [], do: raise(ArgumentError, "expected a column in :partition_by")

    if not is_binary(name) or Path.basename(name) != name or Path.extname(name) != ".vortex",
      do: raise(ArgumentError, ":file_name must be a plain name that ends in .vortex")

    {timeout, opts} = opts |> Keyword.delete(:schema) |> Keyword.pop(:timeout, 30_000)
    Options.uint!(timeout, :timeout, 1, 3_600_000)

    {batches, schema} =
      case input do
        {:array, array} -> {[array], DType.fields(Array.dtype(array))}
        {:batches, batches, schema} -> {batches, schema}
      end

    if schema, do: check!(schema, keys)

    # The producer may raise at any time, so the open files are kept outside of the loop.
    files = :ets.new(:files, [:private])

    state = %__MODULE__{
      destination: destination,
      name: name,
      keys: keys,
      most: most,
      opts: opts,
      timeout: timeout,
      files: files
    }

    try do
      Enum.reduce(batches, schema && DType.normalize_fields(schema), &append!(&1, &2, state))
      {:ok, finish!(state)}
    after
      for {_, file} <- :ets.tab2list(files), do: discard(file)
      :ets.delete(files)
    end
  end

  defp append!(%Array{} = batch, schema, state) do
    fields = DType.fields(Array.dtype(batch))

    cond do
      schema == nil ->
        check!(fields, state.keys)

      schema != fields ->
        {path, reason} = DType.first_difference({:struct, schema}, Array.dtype(batch))
        raise Error.new(:schema_mismatch, :write, %{path: path, reason: reason})

      true ->
        :ok
    end

    kept = Enum.map(fields, &elem(&1, 0)) -- state.keys
    keys = Array.evaluate!(batch, columns(state.keys))
    rest = Array.evaluate!(batch, columns(kept))

    case Native.array_split(keys.reference, rest.reference, state.most) do
      {:ok, {keys, parts}} ->
        rows = {:ok, keys} |> native!() |> Array.to_rows!()

        for {row, part} <- Enum.zip(rows, parts) do
          folder = Path.join(for key <- state.keys, do: Dataset.folder(key, row[key]))
          part = native!({:ok, part})
          file = file!(folder, Array.dtype(part), state)
          file.writer |> Writer.append(part, timeout: state.timeout) |> done!(file)
        end

      {:error, :resource_limit} ->
        too_many!(state)

      error ->
        native!(error)
    end

    fields
  end

  defp append!(_batch, _schema, _state),
    do: raise(Error.new(:schema_mismatch, :write, %{reason: "a batch is not a native table"}))

  defp columns(names), do: %Expr{ast: {:pack, for(name <- names, do: {name, {:path, [name]}})}}
  defp native!(result), do: result |> Array.from_native(:write) |> Error.unwrap!()
  defp done!(result, file), do: result |> Error.at(file.path) |> Error.unwrap!()

  defp check!(fields, keys) when is_list(fields) do
    types = Map.new(DType.normalize_fields(fields))

    for key <- keys do
      case types do
        %{^key => dtype} ->
          if not folder?(dtype) do
            details = %{path: key, reason: "partition by integers, text, dates or booleans"}
            raise Error.new(:unsupported_type, :write, details)
          end

        _ ->
          raise Error.new(:invalid_expression, :write, %{reason: :unknown_field, path: [key]})
      end
    end

    if Map.keys(types) -- keys == [],
      do: raise(ArgumentError, "keep at least one column that is not in :partition_by")
  end

  defp check!(_dtype, _keys),
    do: raise(Error.new(:schema_mismatch, :write, %{reason: ":partition_by needs a table"}))

  defp folder?({:nullable, dtype}), do: folder?(dtype)
  defp folder?({:date, :days}), do: true
  defp folder?(dtype), do: dtype in [:utf8, :bool, :i8, :i16, :i32, :i64, :u8, :u16, :u32, :u64]

  defp too_many!(state) do
    details = %{limit: :max_partitions, max_partitions: state.most}
    hint = "choose a column with fewer values or raise the limit"
    raise Error.new(:resource_limit, :write, Map.put(details, :hint, hint))
  end

  defp file!(folder, dtype, state) do
    case :ets.lookup(state.files, folder) do
      [{_, file}] ->
        file

      [] ->
        if :ets.info(state.files, :size) == state.most, do: too_many!(state)
        file = open!(state.destination, folder, dtype, state)
        :ets.insert(state.files, {folder, file})
        file
    end
  end

  defp open!({:object, client, prefix}, folder, dtype, state) do
    key = Path.join([String.trim_trailing(prefix, "/"), folder, state.name]) |> String.trim("/")
    {local, upload} = Keyword.split(state.opts, [:max_batch_bytes | Writer.policy_keys()])
    staged = client |> Storage.stage(key, [timeout: state.timeout] ++ upload) |> Error.unwrap!()
    local = local ++ [durability: :none, session: client.session]

    case Writer.open(staged.path, dtype, any_size(local)) do
      {:ok, writer} ->
        %{writer: writer, staged: staged, path: key}

      error ->
        Storage.close_stage(staged)
        Error.unwrap!(error)
    end
  end

  defp open!(destination, folder, dtype, state) do
    path = Path.join([destination, folder, state.name])

    with {:error, reason} <- File.mkdir_p(Path.dirname(path)) do
      code = if reason in [:eacces, :eperm], do: :permission_denied, else: :io
      raise Error.new(code, :write, %{hint: "its folder cannot be created"}, path)
    end

    writer = path |> Writer.open(dtype, any_size(state.opts)) |> Error.unwrap!()
    %{writer: writer, staged: nil, path: path}
  end

  defp any_size(opts), do: Keyword.put_new(opts, :max_batch_bytes, 0x7FFFFFFFFFFFFFFF)

  # The most files that are finished and uploaded at the same time.
  @window 8
  # The most bytes of files that are uploaded at the same time, which are all in memory. A single
  # request can take as much.
  @upload_bytes 64 * 1024 * 1024

  # Finishes the files, which does most of the compression of small ones, and uploads those for a
  # store, several at a time. They start in a fixed order. When one fails, only files before it
  # still go on, so that the error is always that of the first file that fails. Then the published
  # files are taken back where possible.
  #
  # A write can always go on with one job at a time. The others only make it faster, so that they
  # start only while nobody waits, and do not count among the requests that may wait: they never
  # turn away another request, such as one of another write.
  defp finish!(state) do
    files = state.files |> :ets.tab2list() |> Enum.sort() |> Enum.with_index()

    {client, session} =
      case state.destination do
        {:object, client, _prefix} -> {client, client.session}
        _path -> {nil, state.opts[:session]}
      end

    window =
      cond do
        not Session.spare?(session) -> 1
        session -> min(@window, session.max_active_jobs)
        true -> @window
      end

    run =
      go(%{
        finish: for({{_folder, file}, index} <- files, do: Map.put(file, :index, index)),
        upload: [],
        running: %{},
        window: window,
        finishing: min(window, max(Vortex.Runtime.stats().worker_threads, 2)),
        published: [],
        unknown: [],
        failed: [],
        timeout: state.timeout,
        session: session,
        client: client,
        transfers: client && Telemetry.transfers(client)
      })

    if run.failed == [] do
      sum = fn key -> run.published |> Enum.map(& &1.summary[key]) |> Enum.sum() end
      %{files: length(run.published), rows: sum.(:rows), bytes: sum.(:bytes)}
    else
      {failed, error} = Enum.min_by(run.failed, fn {file, _} -> file.index end)
      unknown = Enum.reject(run.unknown, &(&1.index == failed.index))
      raise take_back(error, Enum.sort_by(run.published ++ unknown, & &1.index))
    end
  end

  defp go(run) do
    case next(run) do
      {step, file} ->
        go(start(run, step, file))

      nil when run.running == %{} ->
        run

      nil ->
        {ref, result} = await(run.running)
        {{step, file}, running} = Map.pop!(run.running, ref)
        go(%{run | running: running} |> transferred(step, result) |> done(step, file, result))
    end
  end

  # What fits beside the work that is running, or `nil`.
  defp next(run) do
    # An atom is greater than every index.
    failed = run.failed |> Enum.map(fn {file, _} -> file.index end) |> Enum.min(fn -> :none end)
    running = Map.values(run.running)
    uploads = for {:upload, file} <- running, do: file
    upload = Enum.find(run.upload, &(&1.index < failed and fits?(&1, uploads)))
    finish = List.first(run.finish)

    cond do
      map_size(run.running) >= run.window -> nil
      upload -> {:upload, upload}
      finish == nil or finish.index > failed -> nil
      length(running) - length(uploads) >= run.finishing -> nil
      true -> {:finish, finish}
    end
    |> then(fn next -> if running == [] or room?(run, next), do: next end)
  end

  defp room?(_run, nil), do: false
  defp room?(run, _next), do: Session.room?(run.session, map_size(run.running))

  # An upload in parts already sends several at once, and has the connection to itself.
  defp fits?(_file, []), do: true

  defp fits?(file, uploads) do
    Enum.all?([file | uploads], & &1.single?) and
      Enum.sum(Enum.map([file | uploads], & &1.summary.bytes)) <= @upload_bytes
  end

  # Files that share the processors, the disk or the connection each take longer. Together they
  # may take as long as one after the other.
  defp timeout(_run, :upload, %{single?: false} = file), do: file.staged.timeout

  defp timeout(run, _step, _file) do
    files = map_size(run.running) + length(run.finish) + length(run.upload)
    run.timeout * min(run.window, files)
  end

  # The process that writes the files owns them, also while a task waits for them.
  defp start(run, step, file) do
    {owner, timeout} = {self(), timeout(run, step, file)}
    extra = run.running != %{}
    file = Map.put_new(file, :until, Request.deadline(run.timeout))

    file =
      if step == :finish,
        do: Map.put(file, :new?, file.staged == nil and not File.exists?(file.path)),
        else: file

    task =
      Task.Supervisor.async_nolink(Vortex.RequestSupervisor, fn ->
        Request.owned_by(owner, extra: extra)

        case step do
          :finish -> Writer.finish(file.writer, timeout: min(timeout, 3_600_000))
          :upload -> Storage.publish_stage(%{file.staged | timeout: timeout}, file.summary)
        end
      end)

    run
    |> Map.update!(step, fn files -> Enum.reject(files, &(&1.index == file.index)) end)
    |> put_in([:running, task.ref], {step, file})
  end

  defp await(running) do
    receive do
      {ref, result} when is_map_key(running, ref) ->
        Process.demonitor(ref, [:flush])
        {ref, result}

      {:DOWN, ref, :process, _pid, _reason} when is_map_key(running, ref) ->
        {ref, {:error, Error.new(:commit_unknown, :write)}}
    end
  end

  # Reports the requests since the last time, which may include some of the uploads still running.
  defp transferred(%{transfers: before} = run, :upload, {outcome, _}) when before != nil,
    do: %{run | transfers: Telemetry.transferred(run.client, :write, before, outcome)}

  defp transferred(run, _step, _result), do: run

  defp done(run, :finish, file, {:ok, summary}) do
    file = file |> Map.put(:summary, summary) |> Map.delete(:until)

    if file.staged do
      file = Map.put(file, :single?, Storage.single_request?(file.staged, summary.bytes))
      %{run | upload: Enum.sort_by([file | run.upload], & &1.index)}
    else
      %{run | published: [file | run.published]}
    end
  end

  defp done(run, :upload, file, {:ok, _}), do: %{run | published: [file | run.published]}

  # Turned away before it started, perhaps because its deadline passed while the others here had
  # the jobs. It gets another chance once one of those is done, with fewer at a time.
  defp done(%{running: running} = run, step, file, {:error, %Error{code: :busy}})
       when running != %{} do
    %{requeue(run, step, file) | window: map_size(running)}
  end

  defp done(run, step, file, {:error, error} = result) do
    # Alone, it was turned away as others filled the queue, perhaps after its own place there was
    # given back between two jobs. The queue of many seldom stays full. In a small one, it fails at
    # once like any other request.
    if error.code == :busy and not is_map_key(error.details, :queued) and
         Session.spare?(run.session) and Request.remaining(file.until) != :expired do
      Process.sleep(10)
      requeue(run, step, file)
    else
      failed(run, file, error, result)
    end
  end

  defp requeue(run, step, file),
    do: Map.update!(run, step, fn files -> Enum.sort_by([file | files], & &1.index) end)

  defp failed(run, file, error, result) do
    {:error, named} = Error.at(result, file.path)
    run = %{run | failed: [{file, named} | run.failed]}

    case error do
      # The file is there, but may not survive a power failure.
      %Error{details: %{published: true}} -> %{run | published: [file | run.published]}
      %Error{code: :commit_unknown} -> %{run | unknown: [file | run.unknown]}
      _ -> run
    end
  end

  # Removes the new files on disk, and names those that stay, or may be there, in the error.
  defp take_back(error, published) do
    remaining =
      for file <- published, not (file.new? and File.rm(file.path) == :ok), do: file.path

    error =
      if match?(%{published: true}, error.details) and error.source not in remaining do
        # It was there without being safe on disk, and is gone now.
        details = %{published: false, reason: "the file could not be made durable"}
        Error.new(:io, error.operation, details, error.source)
      else
        error
      end

    if remaining == [] do
      error
    else
      hint = "some files of this call remain, see details.remaining"
      details = Map.merge(error.details, %{remaining: remaining, hint: hint})
      Error.new(error.code, error.operation, details, error.source)
    end
  end

  # Does nothing to a file that is already published.
  defp discard(file) do
    Writer.abort(file.writer)
    if file.staged, do: Storage.close_stage(file.staged)
  end
end
