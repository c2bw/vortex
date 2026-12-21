defmodule Vortex.Partitions do
  @moduledoc false
  # Writes one file per distinct value of some columns, in folders that `Vortex.Dataset` reads
  # back as columns. Every file stays open until the data ends, so rows may come in any order.
  # Raises errors, which `Vortex.write/3` returns.

  alias Vortex.{Array, Dataset, DType, Error, Expr, Native, Options, Storage, Writer}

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

  # In a fixed order. When one file fails, those before it are taken back where possible.
  defp finish!(state) do
    files = state.files |> :ets.tab2list() |> Enum.sort_by(&elem(&1, 0)) |> Enum.map(&elem(&1, 1))
    total = %{files: 0, rows: 0, bytes: 0}

    {published, result} =
      Enum.reduce_while(files, {[], {:ok, total}}, fn file, {published, {:ok, total}} ->
        file = Map.put(file, :new?, file.staged == nil and not File.exists?(file.path))

        case publish(file, state.timeout) do
          {:ok, summary} ->
            total = %{
              files: total.files + 1,
              rows: total.rows + summary.rows,
              bytes: total.bytes + summary.bytes
            }

            {:cont, {[file | published], {:ok, total}}}

          {:error, %Error{details: %{published: true}}} = error ->
            # The file is there, but may not survive a power failure.
            {:halt, {[file | published], error}}

          error ->
            {:halt, {published, error}}
        end
      end)

    with {:error, error} <- result, do: raise(take_back(error, Enum.reverse(published)))
    Error.unwrap!(result)
  end

  defp publish(file, timeout) do
    with {:ok, summary} <- Writer.finish(file.writer, timeout: timeout),
         {:ok, _} <-
           if(file.staged, do: Storage.publish_stage(file.staged, summary), else: {:ok, nil}),
         do: {:ok, summary},
         else: (error -> Error.at(error, file.path))
  end

  # Removes the new files on disk, and names those that stay in the error.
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
