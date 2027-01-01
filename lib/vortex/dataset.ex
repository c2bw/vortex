defmodule Vortex.Dataset do
  @moduledoc """
  Many files queried as one table.

  Open a dataset, then use it with the query functions of `Vortex` as you would a file:

      {:ok, events} = Vortex.Dataset.open("events/")

      events
      |> Vortex.filter(Vortex.expr(year == 2026 and status >= 500))
      |> Vortex.select([:id, :status])
      |> Vortex.stream!()
      |> Enum.each(&handle_batch/1)

      {:ok, rows} = Vortex.count(events)

  ## Partition columns

  Folders named `key=value`, as in `events/year=2026/month=12/part-0.vortex`, become columns
  that come after those of the files. Values are integers when all of them are, then dates,
  and text otherwise. A filter on these columns skips whole files without opening them, also
  when it needs other columns too, as in `(year == 2025 and id > 9) or (year == 2026 and id < 5)`.
  `Vortex.write/3` creates such folders with `:partition_by`.

  ## Files with different columns

  All files must have the schema of the first one, except that a column that may hold nulls need
  not do so in every file. With `missing: nil`, the files may differ more: a column may be absent
  from some, which gives nulls there, and may hold nulls in any of them.

  ## Reading

  Whole results, counts and aggregates read several files at a time and combine them in order.
  `Vortex.stream!/2` returns one file after another, but starts on the next three early when the
  query has a filter. A query with a limit stops at the first file that reaches it. With a filter
  too, it reads more and more files at a time as long as that takes. `Vortex.row_range/3`,
  `Vortex.prepare/1` and cursors work on a single file.

  The list of files is fixed when the dataset is opened, and each file's schema is checked when
  the file is read. Files must not change while the dataset is in use.
  """

  alias Vortex.{Array, DType, Error, Expr, Groups, Options, Request, Scan}
  alias Vortex.{Session, Storage, Window}

  # `files` pairs each source with its partition values. `fields` are the columns that files
  # hold, or nil when they are not tables.
  @enforce_keys [:files, :schema, :fields, :partitions, :missing, :concurrency]
  defstruct @enforce_keys ++ [session: nil]

  @opaque t :: %__MODULE__{
            files: [{Vortex.source(), %{String.t() => term()}}],
            schema: DType.fields() | DType.t(),
            fields: DType.fields() | nil,
            partitions: DType.fields(),
            missing: nil | :error,
            concurrency: pos_integer(),
            session: Session.t() | nil
          }

  @doc """
  Opens many files as one table. The files are:

    * a folder: every `.vortex` file below it, in path order;
    * a glob, such as `"events/*/part-*.vortex"`, in path order;
    * `Vortex.Storage.object(client, "events/")`: every `.vortex` object whose key starts with
      this prefix, in key order;
    * a list of sources, in list order. A source is anything `Vortex.open/2` accepts.

  Options:

    * `:partitions` - keeps only files below matching `key=value` folders. With
      `partitions: [year: 2026]`, only paths with a `year=2026` folder remain. Values compare as
      text, and `nil` stands for a missing one.
    * `:partition_columns` - `false` ignores `key=value` folders. A list such as
      `[year: :i32, day: :utf8]` chooses the columns and their types. By default, a folder whose
      names are all integers or all dates gives those, so `code=007` becomes `7`; `code: :utf8`
      keeps the text.
    * `:missing` - `:error` by default. With `nil`, a column that only some files have is null
      for the others. This opens every file once to read its schema.
    * `:concurrency` - the most files to read at a time, by default the number of schedulers and
      at most 8. It can be 1 to 16. `Vortex.collect/2` may hold that many results while it joins them.
    * `:session` - a `Vortex.Session` whose job limit covers every read of the dataset. Files of
      a storage client use the session of the client unless this gives another.
    * `:timeout` - the milliseconds that opening may take, 30,000 or the default of the session.
      Queries take a timeout of their own.

  The first file is opened to read the schema.
  """
  @spec open(String.t() | {:object, Storage.t(), String.t()} | [Vortex.source()], keyword()) ::
          {:ok, t()} | {:error, Error.t()}
  def open(files, opts \\ []) do
    {session, opts} = Keyword.pop(opts, :session)

    with {:ok, opts} <- session_options(Session.validate!(session), opts),
         do: open_files(files, session, opts)
  end

  defp session_options(nil, opts), do: {:ok, opts}
  defp session_options(session, opts), do: Session.options(session, opts)

  defp open_files(files, session, opts) do
    opts =
      Options.request!(opts,
        partitions: [],
        partition_columns: true,
        missing: :error,
        concurrency: min(System.schedulers_online(), 8)
      )

    if opts[:missing] not in [nil, :error],
      do: raise(ArgumentError, ":missing must be nil or :error")

    concurrency = Options.uint!(opts[:concurrency], :concurrency, 1, 16)
    wanted = Enum.map(opts[:partitions], fn {key, value} -> {"#{key}", value && "#{value}"} end)
    deadline = Request.deadline(opts[:timeout])
    schema_of = &schema_of(&1, session, deadline)

    with {:ok, sources} <- sources_of(files, session, opts[:timeout]),
         {:ok, sources} <- nonempty(Enum.filter(sources, &in_folders?(&1, wanted))),
         {:ok, fields} <- file_fields(sources, opts[:missing], concurrency, schema_of),
         {:ok, partitions, values} <-
           partition_columns(sources, fields, opts[:partition_columns]) do
      {:ok,
       %__MODULE__{
         files: Enum.zip(sources, values),
         schema: if(is_list(fields), do: fields ++ partitions, else: fields),
         fields: if(is_list(fields), do: fields),
         partitions: partitions,
         missing: opts[:missing],
         concurrency: concurrency,
         session: session
       }}
    end
  end

  @doc "Opens a dataset or raises a typed error."
  @spec open!(String.t() | {:object, Storage.t(), String.t()} | [Vortex.source()], keyword()) ::
          t()
  def open!(files, opts \\ []), do: Error.unwrap!(open(files, opts))

  @doc "Returns the files of a dataset, in reading order."
  @spec sources(t()) :: [Vortex.source()]
  def sources(%__MODULE__{files: files}), do: Enum.map(files, &elem(&1, 0))

  defp sources_of(path, _session, _timeout) when is_binary(path) do
    # As the pattern `**/*.vortex` does, but the name of the folder may hold any character.
    if File.dir?(path),
      do: path |> Vortex.Native.folder_files() |> Error.translate(:open),
      else: {:ok, path |> Path.wildcard() |> Enum.filter(&File.regular?/1) |> Enum.sort()}
  end

  defp sources_of({:object, %Storage{} = client, prefix}, session, timeout) do
    lister = %{client | session: session || client.session}

    with {:ok, objects} <- Storage.list(lister, prefix, timeout: timeout) do
      {:ok,
       for(%{key: key} <- objects, String.ends_with?(key, ".vortex"), do: {:object, client, key})}
    end
  end

  defp sources_of(sources, _session, _timeout) when is_list(sources), do: {:ok, sources}

  defp nonempty([]),
    do: {:error, Error.new(:not_found, :open, %{hint: "no file matches the dataset"})}

  defp nonempty(sources), do: {:ok, sources}

  ## Partition columns

  # Written by Hive, Spark and others for a missing value.
  @null_folder "__HIVE_DEFAULT_PARTITION__"

  defp in_folders?(_source, []), do: true

  defp in_folders?(source, wanted) do
    folders = folders(source)
    values = Enum.flat_map(folders, &folder_value/1)

    # A value as it was written, or as it stands in the name of the folder. The name for a missing
    # value is no value.
    Enum.all?(wanted, fn {key, value} ->
      {key, value} in values or
        (value not in [nil, @null_folder] and "#{key}=#{value}" in folders)
    end)
  end

  defp folders({:object, _, key}), do: folders(key)
  defp folders(path) when is_binary(path), do: path |> Path.dirname() |> Path.split()
  defp folders(_source), do: []

  @doc false
  def folder(key, nil), do: "#{folder_key(key)}=#{@null_folder}"
  def folder(key, value), do: "#{folder_key(key)}=#{value |> to_string() |> folder_text()}"

  # The same text as a value, which must not become a missing one.
  defp folder_text(@null_folder = "_" <> rest), do: "%5F" <> rest
  defp folder_text(text), do: escape(text)

  # A folder whose name starts with a dot is hidden.
  defp folder_key("." <> rest), do: "%2E" <> escape(rest)
  defp folder_key(key), do: escape(key)

  defp escape(text), do: URI.encode(text, &(URI.char_unreserved?(&1) or &1 in ~c" +,@"))

  defp folder_values(source),
    do: source |> folders() |> Enum.flat_map(&folder_value/1) |> Map.new()

  defp folder_value(folder) do
    case String.split(folder, "=", parts: 2) do
      [key, value] when key != "" ->
        [{unescape(key), if(value != @null_folder, do: unescape(value))}]

      _ ->
        []
    end
  end

  defp unescape(text) do
    decoded = URI.decode(text)
    if String.valid?(decoded), do: decoded, else: text
  rescue
    ArgumentError -> text
  end

  defp partition_columns(sources, fields, choice) when choice == false or not is_list(fields),
    do: {:ok, [], Enum.map(sources, fn _ -> %{} end)}

  defp partition_columns(sources, fields, choice) do
    values = Enum.map(sources, &folder_values/1)

    {names, chosen} =
      case choice do
        true ->
          # Only keys that every file has, and that are not columns of the files already.
          held = Enum.map(fields, &elem(&1, 0))

          shared =
            values
            |> Enum.map(&Map.keys/1)
            |> Enum.reduce(fn keys, common -> Enum.filter(common, &(&1 in keys)) end)

          order =
            sources
            |> hd()
            |> folders()
            |> Enum.map(&(&1 |> String.split("=") |> hd() |> unescape()))

          {Enum.sort_by(shared -- held, &Enum.find_index(order, fn key -> key == &1 end)), %{}}

        columns when is_list(columns) ->
          columns = DType.normalize_fields(columns)
          {Enum.map(columns, &elem(&1, 0)), Map.new(columns)}

        _ ->
          raise ArgumentError, ":partition_columns must be a boolean or a schema"
      end

    Enum.reduce_while(names, {:ok, [], Enum.map(values, fn _ -> %{} end)}, fn name, acc ->
      {:ok, columns, typed} = acc

      case typed_values(name, Enum.map(values, &Map.get(&1, name)), chosen[name]) do
        {:ok, dtype, parsed} ->
          typed = Enum.zip_with(typed, parsed, &Map.put(&1, name, &2))
          {:cont, {:ok, [{name, dtype} | columns], typed}}

        error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, columns, typed} -> {:ok, Enum.reverse(columns), typed}
      error -> error
    end
  end

  defp typed_values(name, values, chosen) do
    types = if chosen, do: [bare(chosen)], else: [:i64, {:date, :days}, :utf8]
    present = Enum.reject(values, &is_nil/1)

    case Enum.find(types, fn type -> Enum.all?(present, &(parse(&1, type) != :error)) end) do
      nil ->
        details = %{field: name, reason: "a folder name does not fit #{inspect(chosen)}"}
        {:error, Error.new(:schema_mismatch, :open, details)}

      type ->
        parsed = Enum.map(values, &(&1 && parse(&1, type)))
        nullable? = match?({:nullable, _}, chosen) or length(present) < length(values)
        {:ok, if(nullable?, do: {:nullable, type}, else: type), parsed}
    end
  end

  @ranges for bits <- [8, 16, 32, 64],
              {kind, low, high} <- [
                {"i", -Integer.pow(2, bits - 1), Integer.pow(2, bits - 1) - 1},
                {"u", 0, Integer.pow(2, bits) - 1}
              ],
              into: %{},
              do: {String.to_atom("#{kind}#{bits}"), {low, high}}

  defp parse(text, type) when is_map_key(@ranges, type) do
    {low, high} = @ranges[type]

    case Integer.parse(text) do
      {value, ""} when value >= low and value <= high -> value
      _ -> :error
    end
  end

  defp parse(text, {:date, :days}) do
    case Date.from_iso8601(text) do
      {:ok, date} -> date
      _ -> :error
    end
  end

  defp parse(text, :bool) when text in ["true", "false"], do: text == "true"
  defp parse(text, :utf8), do: text
  defp parse(_text, type) when type in [:bool], do: :error

  defp parse(_text, type) do
    raise ArgumentError,
          "a partition column is an integer, a boolean, {:date, :days} or :utf8, " <>
            "got: #{inspect(type)}"
  end

  defp bare({:nullable, dtype}), do: dtype
  defp bare(dtype), do: dtype

  defp nullable({:nullable, _} = dtype), do: dtype
  defp nullable(dtype), do: {:nullable, dtype}

  ## Schemas

  defp file_fields([first | _], :error, _concurrency, schema_of), do: schema_of.(first)

  defp file_fields(sources, nil, concurrency, schema_of) do
    sources
    |> Window.stream(concurrency, schema_of)
    |> Stream.zip(sources)
    |> Enum.reduce_while({nil, 0}, fn
      {{:ok, fields}, source}, {merged, count} when is_list(fields) ->
        case merge_fields(merged, fields) do
          {:error, details} ->
            {:halt, {:error, Error.new(:schema_mismatch, :open, details, name(source))}}

          merged ->
            {:cont, {merged, count + 1}}
        end

      {{:ok, _dtype}, source}, _acc ->
        details = %{hint: "missing: nil needs files that hold tables"}
        {:halt, {:error, Error.new(:schema_mismatch, :open, details, name(source))}}

      {error, _source}, _acc ->
        {:halt, error}
    end)
    |> case do
      {:error, _} = error ->
        error

      {merged, count} ->
        {:ok,
         Enum.map(merged, fn {name, dtype, seen} ->
           {name, if(seen < count, do: nullable(dtype), else: dtype)}
         end)}
    end
  end

  # Fields in order of first appearance, with the number of files that have them.
  defp merge_fields(nil, fields), do: Enum.map(fields, fn {name, dtype} -> {name, dtype, 1} end)

  defp merge_fields(merged, fields) do
    Enum.reduce_while(fields, merged, fn {name, dtype}, merged ->
      case List.keyfind(merged, name, 0) do
        nil ->
          {:cont, merged ++ [{name, dtype, 1}]}

        {_, known, seen} ->
          if bare(known) == bare(dtype) do
            dtype = if known == dtype, do: dtype, else: nullable(dtype)
            {:cont, List.keyreplace(merged, name, 0, {name, dtype, seen + 1})}
          else
            {path, reason} = DType.first_difference(bare(known), bare(dtype), name)
            {:halt, {:error, %{path: path, reason: reason}}}
          end
      end
    end)
  end

  defp schema_of(source, session, deadline) do
    open = &Vortex.open(source, timeout: &1, session: session)

    with {:ok, file} <- Request.within(deadline, :open, open) do
      schema = Vortex.schema(file)
      Vortex.close(file)
      {:ok, schema}
    end
  end

  @doc false
  # Opens one file for a plan over the dataset and rewrites the plan for it.
  def open_file(%Scan{file: %__MODULE__{} = dataset} = plan, {source, values}, timeout) do
    with {:ok, file} <- Vortex.open(source, timeout: timeout, session: dataset.session) do
      actual = Vortex.schema(file)

      case accept(dataset, actual) do
        :same when dataset.partitions == [] ->
          {:ok, %{plan | file: file}}

        {:error, details} ->
          Vortex.close(file)
          {:error, Error.new(:schema_mismatch, :dataset, details, name(source))}

        _ ->
          {:ok, localize(%{plan | file: file}, dataset, Map.new(actual), values)}
      end
    end
  end

  defp accept(%{fields: fields}, fields), do: :same
  defp accept(%{fields: nil, schema: schema}, schema), do: :same

  defp accept(%{missing: nil, fields: fields}, actual) when is_list(actual) do
    known = Map.new(fields)

    Enum.find_value(actual, :adapted, fn {name, dtype} ->
      case known do
        %{^name => expected} when expected == dtype -> nil
        %{^name => {:nullable, ^dtype}} -> nil
        %{^name => expected} -> difference(expected, dtype, name)
        _ -> {:error, %{path: name, reason: "the field is new since the dataset was opened"}}
      end
    end)
  end

  # A file without nulls is written with a type that has none, which fits a column that may.
  defp accept(%{fields: [_ | _] = fields} = dataset, actual) when is_list(actual) do
    fits? = fn
      {{name, dtype}, {name, dtype}} -> true
      {{name, {:nullable, dtype}}, {name, dtype}} -> true
      _ -> false
    end

    if length(fields) == length(actual) and Enum.all?(Enum.zip(fields, actual), fits?),
      do: :adapted,
      else: differs(dataset, actual)
  end

  defp accept(dataset, actual), do: differs(dataset, actual)

  defp differs(%{fields: fields} = dataset, actual) do
    as_dtype = &if(is_list(&1), do: {:struct, &1}, else: &1)

    {:error, details} =
      difference(as_dtype.(fields || dataset.schema), as_dtype.(actual), "")

    names = fn fields -> Enum.map(fields, &elem(&1, 0)) end

    # What `missing: nil` is for.
    if is_list(fields) and is_list(actual) and
         (names.(fields) != names.(actual) or details.reason =~ "nullable"),
       do: {:error, Map.put(details, :hint, "open the dataset with missing: nil to allow this")},
       else: {:error, details}
  end

  defp difference(expected, actual, path) do
    {path, reason} = DType.first_difference(expected, actual, path)
    {:error, %{path: path, reason: reason}}
  end

  defp name({:object, _, key}), do: key
  defp name(path) when is_binary(path), do: path
  defp name(_source), do: nil

  ## Plans for one file

  # Partition columns become their value, and columns that the file lacks become nulls. What the
  # query returns is cast to the dtypes of the dataset; its filter needs no casts, which would
  # keep it from using the statistics of the file.
  defp localize(plan, dataset, actual, values) do
    schema = Map.new(dataset.schema)

    column = fn cast? ->
      fn [name | rest] = path ->
        case {values, actual, schema} do
          {%{^name => value}, _, _} when rest == [] ->
            {:literal, value, schema[name]}

          {_, %{^name => dtype}, %{^name => expected}} when dtype != expected and cast? ->
            case nested(expected, rest) do
              nil -> {:path, path}
              dtype -> {:cast, {:path, path}, dtype}
            end

          {_, %{^name => _}, _} ->
            {:path, path}

          {_, _, %{^name => expected}} ->
            case nested(expected, rest) do
              nil -> {:path, path}
              dtype -> {:literal, nil, nullable(dtype)}
            end

          _ ->
            {:path, path}
        end
      end
    end

    names = Enum.map(dataset.schema, &elem(&1, 0))
    root = &{:pack, for(name <- names, do: {name, &1.([name])})}
    rewrite = fn ast, column -> Expr.rewrite(ast, column, root.(column)) end

    projection =
      case plan.projection do
        nil ->
          elem(root.(column.(true)), 1)

        fields when is_list(fields) ->
          for {n, ast} <- fields, do: {n, rewrite.(ast, column.(true))}

        ast ->
          rewrite.(ast, column.(true))
      end

    predicate =
      plan.predicate && %Expr{ast: rewrite.(plan.predicate.ast, column.(false))}

    %{plan | projection: projection, predicate: predicate}
  end

  # The dtype of a field inside a struct column; nullable when any struct around it is.
  defp nested(dtype, []), do: dtype

  defp nested({:nullable, dtype}, path) do
    with dtype when dtype != nil <- nested(dtype, path), do: nullable(dtype)
  end

  defp nested({:struct, fields}, [name | rest]) do
    with {_, dtype} <- List.keyfind(fields, name, 0), do: nested(dtype, rest)
  end

  defp nested(_dtype, _path), do: nil

  @doc false
  # The files that a plan can match, judged by what its conditions say about partition columns,
  # and the plan without the conditions on partition columns alone. A plan that matches no file
  # keeps the first one, to check the query and give the result its type, but reads no rows.
  def prune(%Scan{file: %__MODULE__{partitions: []} = dataset} = plan), do: {dataset.files, plan}
  def prune(%Scan{file: dataset, predicate: nil} = plan), do: {dataset.files, plan}

  def prune(%Scan{file: dataset} = plan) do
    names = Enum.map(dataset.partitions, &elem(&1, 0))
    {decided, rest} = plan.predicate.ast |> conditions() |> Enum.split_with(&only?(&1, names))
    weaker = for ast <- rest, weaker = weaken(ast, names), do: weaker

    case matching(dataset, decided, weaker) do
      {:ok, kept} ->
        rest = if rest != [], do: %Expr{ast: join(rest)}
        plan = if decided == [], do: plan, else: %{plan | predicate: rest}

        case Enum.filter(Enum.zip(dataset.files, kept), &elem(&1, 1)) do
          [] -> {[hd(dataset.files)], %{plan | limit: 0}}
          files -> {Enum.map(files, &elem(&1, 0)), plan}
        end

      # An invalid condition is reported by the first file.
      _ ->
        {dataset.files, plan}
    end
  end

  # A condition on partition columns that is true wherever `ast` is, or nil. An `or` is true when
  # one side is, so both sides must say something. Nothing else is looked into: below a `not`, a
  # weaker condition would be a stronger one.
  defp weaken({:and, lhs, rhs}, names) do
    case {weaken(lhs, names), weaken(rhs, names)} do
      {nil, rhs} -> rhs
      {lhs, nil} -> lhs
      {lhs, rhs} -> {:and, lhs, rhs}
    end
  end

  defp weaken({:or, lhs, rhs}, names) do
    with lhs when lhs != nil <- weaken(lhs, names),
         rhs when rhs != nil <- weaken(rhs, names),
         do: {:or, lhs, rhs}
  end

  defp weaken(ast, names), do: if(only?(ast, names) or Scan.paths(ast) == [], do: ast)

  defp conditions({:and, lhs, rhs}), do: conditions(lhs) ++ conditions(rhs)
  defp conditions(ast), do: [ast]
  defp join(conditions), do: Enum.reduce(conditions, &{:and, &2, &1})

  defp only?(ast, names) do
    case Scan.paths(ast) do
      :all -> false
      paths -> paths != [] and Enum.all?(paths, &(match?([_], &1) and hd(&1) in names))
    end
  end

  defp matching(_dataset, [], []), do: :error

  # A weaker condition can fail for some partition, as in `10 / day > 1`, where the others do not.
  defp matching(dataset, [_ | _] = decided, [_ | _] = weaker) do
    with {:error, _} <- matching(dataset, decided ++ weaker, []),
         do: matching(dataset, decided, [])
  end

  defp matching(dataset, decided, weaker) do
    condition = join(decided ++ weaker)

    columns =
      for {name, _} <- dataset.partitions,
          do: {name, Enum.map(dataset.files, fn {_, values} -> values[name] end)}

    with {:ok, table} <- Array.from_columns(columns, schema: dataset.partitions),
         {:ok, kept} <- Array.evaluate(table, %Expr{ast: condition}),
         true <- Array.dtype(kept) in [:bool, {:nullable, :bool}],
         {:ok, kept} <- Array.to_list(kept, max_rows: length(dataset.files)),
         do: {:ok, Enum.map(kept, &(&1 == true))}
  end

  ## Running a query over the files

  # Runs `work` on the plan of each file and hands the results to `join` in order. `work`
  # returns its result; `join` returns the rows used and the new accumulator. Both get the
  # deadline, which covers all files and joining them. Files run at the same time unless a limit
  # makes each depend on the ones before.
  #
  # With a filter, a limit may still need many files. Given `fit`, those after the first start
  # early, with a limit that may be too high. `fit` turns such a result into what the rows that
  # are left would give, or returns `:again` to run the file with the right limit.
  defp run(plan, timeout, operation, acc, work, join, fit \\ nil) do
    deadline = Request.deadline(timeout)
    {files, plan} = prune(plan)
    # Every file runs in its own process, which gets a copy of the plan.
    plan = %{plan | file: %{plan.file | files: []}}

    one = fn file, left ->
      open = &open_file(%{plan | limit: left}, file, &1)

      with {:ok, plan} <- Request.within(deadline, operation, open) do
        try do
          work.(plan, deadline)
        after
          Vortex.close(plan.file)
        end
      end
    end

    step = fn result, {:ok, left, acc} ->
      with {:ok, result} <- result,
           {:ok, rows, acc} <- join.(result, acc, deadline) do
        left = left && left - rows
        {if(left && left <= 0, do: :halt, else: :cont), {:ok, left, acc}}
      else
        error -> {:halt, error}
      end
    end

    in_turn = fn files, state ->
      Enum.reduce_while(files, state, fn file, {:ok, left, _} = state ->
        step.(one.(file, left), state)
      end)
    end

    start = {:ok, plan.limit, acc}

    cond do
      match?([_], files) ->
        in_turn.(files, start)

      plan.limit == nil ->
        files
        |> Window.stream(plan.file.concurrency, &one.(&1, nil))
        |> Enum.reduce_while(start, step)

      fit != nil and plan.predicate != nil and most_early(plan.file, files) > 1 ->
        # Often the first file is enough.
        case step.(one.(hd(files), plan.limit), start) do
          {:cont, state} ->
            most = most_early(plan.file, files)
            {rest, state} = early(tl(files), most, deadline, state, one, step, fit)
            in_turn.(rest, state)

          {:halt, state} ->
            state
        end

      true ->
        in_turn.(files, start)
    end
    |> case do
      {:ok, _left, acc} -> {:ok, acc}
      error -> error
    end
  end

  # Runs files at the same time, each with the limit known when it starts. Returns the state and the
  # files still to run in turn: a failure with too high a limit may come from rows that are not
  # needed.
  defp early(files, most, deadline, {:ok, left, _} = state, one, step, fit) do
    current = :atomics.new(1, signed: false)
    :atomics.put(current, 1, left)

    files
    |> Window.stream(
      most,
      fn file ->
        limit = :atomics.get(current, 1)
        {limit, one.(file, limit)}
      end,
      first: 2,
      deadline: deadline
    )
    |> Enum.reduce_while({files, state}, fn {limit, result}, {files, {:ok, left, _} = state} ->
      fitted =
        case result do
          _ when limit == left -> result
          {:ok, result} -> fit.(result, left)
          {:error, _} -> :again
        end

      with result when result != :again <- fitted,
           {:cont, {:ok, left, _} = state} <- step.(result, state) do
        :atomics.put(current, 1, left)
        {:cont, {tl(files), state}}
      else
        :again -> {:halt, {files, state}}
        {:halt, state} -> {:halt, {[], state}}
      end
    end)
  end

  # How many files with a limit may run at the same time. A session that lets few requests wait
  # would turn some away with `:busy`. As many as may run and as may wait there have a place. The
  # runtime has places for the highest concurrency.
  defp most_early(dataset, files) do
    case session(dataset, files) do
      nil -> dataset.concurrency
      session -> min(dataset.concurrency, session.max_active_jobs + session.max_queued)
    end
  end

  defp session(%{session: nil}, [{{:object, %Storage{session: session}, _}, _} | _]), do: session
  defp session(%{session: session}, _files), do: session

  # A step of `work` that one native job does.
  defp job(operation, submit),
    do: fn plan, deadline -> Request.within(deadline, operation, &submit.(plan, &1)) end

  @doc false
  def count(plan, timeout) do
    work = job(:count, &Scan.count_rows/2)
    join = fn rows, total, _ -> {:ok, rows, total + rows} end
    run(plan, timeout, :count, 0, work, join, &{:ok, min(&1, &2)})
  end

  @doc false
  def collect(plan, {max_rows, max_bytes} = limits, timeout) do
    work = job(:collect, &Scan.collect(&1, limits, &2))
    # A slice would keep the memory of all rows.
    fit = &if(Array.length(&1) <= &2, do: {:ok, &1}, else: :again)

    join = fn array, {arrays, rows, bytes}, _deadline ->
      length = Array.length(array)
      {rows, bytes} = {rows + length, bytes + Array.nbytes(array)}

      if rows > max_rows or bytes > max_bytes,
        do: {:error, Error.new(:resource_limit, :collect)},
        else: {:ok, length, {[array | arrays], rows, bytes}}
    end

    run(plan, timeout, :collect, {[], 0, 0}, work, join, fit)
    |> case do
      {:ok, {[array], _, _}} ->
        {:ok, array}

      # Joining only lists the arrays, without copying them.
      {:ok, {arrays, _, _}} ->
        Array.concat(Enum.reverse(arrays), max_rows: max_rows, max_bytes: max_bytes)

      error ->
        Error.limited(error, limits)
    end
  end

  @doc false
  # Returns the stored value and its dtype, as `Vortex.Scan.reduce/3` does.
  def reduce(plan, operation, timeout) do
    work = counted(operation, &Scan.reduce(&1, operation, &2))

    run(plan, timeout, operation, {nil, nil}, work, fn {{value, dtype}, rows}, {total, _}, _ ->
      {:ok, rows, {merge(operation, total, value), dtype}}
    end)
    |> in_range(operation)
  end

  # Each file checks its own sum, and this the sum of them. Decimals are integers here, without
  # their point.
  defp in_range({:ok, {total, dtype}} = result, :sum) when is_integer(total) do
    {low, high} =
      case bare(dtype) do
        {:decimal, precision, _scale} ->
          most = Integer.pow(10, min(precision + 10, 76)) - 1
          {-most, most}

        dtype when dtype in [:i8, :i16, :i32, :i64] ->
          @ranges.i64

        _ ->
          @ranges.u64
      end

    if total < low or total > high, do: {:error, Error.new(:overflow, :sum)}, else: result
  end

  defp in_range(result, _operation), do: result

  @doc false
  # Finds the first rows of each file in the order of the keys, and keeps the first of those seen
  # so far. Parts come in the order of the files, so equal rows keep theirs.
  def top(plan, count, descending, max_bytes, timeout) do
    shared = Vortex.Native.top_shared(hd(descending))
    work = job(:top, &Scan.top(&1, count, descending, max_bytes, shared, &2))

    run(plan, timeout, :top, nil, work, fn
      part, nil, _deadline ->
        {:ok, 0, part}

      part, best, deadline ->
        with {:ok, :ok} <-
               Request.within(deadline, :top, fn left ->
                 best |> Vortex.Native.top_merge(part, shared, left) |> Error.translate(:top)
               end),
             do: {:ok, 0, best}
    end)
  end

  @doc false
  def group(plan, %Groups{} = groups, operation, timeout) do
    work = counted(operation, &Scan.group(&1, groups, operation, &2))

    run(plan, timeout, operation, nil, work, fn {part, rows}, into, deadline ->
      with {:ok, into} <-
             Request.within(deadline, operation, fn left ->
               Groups.merge(into, part, groups, operation, left)
             end),
           do: {:ok, rows, into}
    end)
  end

  # Adds the number of rows that were used, which only a limit needs.
  defp counted(operation, submit) do
    work = job(operation, submit)
    count = job(operation, &Scan.count_rows/2)

    fn plan, deadline ->
      with {:ok, result} <- work.(plan, deadline),
           {:ok, rows} <- if(plan.limit, do: count.(plan, deadline), else: {:ok, 0}),
           do: {:ok, {result, rows}}
    end
  end

  # Values as they are stored, so decimals and times are integers.
  defp merge(_operation, nil, value), do: value
  defp merge(_operation, total, nil), do: total
  defp merge(:min, a, b), do: if(compare(a, b) == :gt, do: b, else: a)
  defp merge(:max, a, b), do: if(compare(a, b) == :lt, do: b, else: a)
  defp merge(:sum, a, b) when is_integer(a) and is_integer(b), do: a + b

  defp merge(:sum, a, b) when is_float(a) and is_float(b) do
    a + b
  rescue
    ArithmeticError -> if a > 0, do: :infinity, else: :neg_infinity
  end

  defp merge(:sum, a, b) when is_float(a), do: b
  defp merge(:sum, a, b) when is_float(b), do: a
  defp merge(:sum, same, same), do: same
  defp merge(:sum, _, _), do: :nan

  defp compare(a, b) do
    case {rank(a), rank(b)} do
      {same, same} -> :eq
      {a, b} when a < b -> :lt
      _ -> :gt
    end
  end

  defp rank(:neg_infinity), do: {0, nil}
  defp rank(:infinity), do: {2, nil}
  defp rank(value), do: {1, value}
end

defimpl Inspect, for: Vortex.Dataset do
  import Inspect.Algebra

  def inspect(dataset, opts) do
    files = Integer.to_string(length(dataset.files))
    concat(["#Vortex.Dataset<files: ", files, ", schema: ", to_doc(dataset.schema, opts), ">"])
  end
end
