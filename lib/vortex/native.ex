defmodule Vortex.Native do
  @moduledoc false

  version = Mix.Project.config()[:version]

  build_mode =
    case System.get_env("VORTEX_NATIVE_MODE") do
      "debug" -> :debug
      "release" -> :release
      _ -> if Mix.env() == :prod, do: :release, else: :debug
    end

  base_url =
    System.get_env("VORTEX_PRECOMPILED_BASE_URL") ||
      Application.compile_env(:vortex, :precompiled_base_url) ||
      "https://github.com/c2bw/vortex/releases/download/v#{version}"

  force_source? =
    System.get_env("VORTEX_BUILD_FROM_SOURCE") in ["1", "true"] or
      System.get_env("RUSTLER_PRECOMPILED_FORCE_BUILD_ALL") in ["1", "true"] or
      Application.compile_env(:rustler_precompiled, :force_build_all, false) == true or
      Application.compile_env(:rustler_precompiled, [:force_build, :vortex], false) == true

  root = Path.expand("../..", __DIR__)
  # Also while the file is missing, so that adding it compiles this module again.
  @external_resource Path.join(root, Vortex.NativeBuild.checksum_file())

  build = Vortex.NativeBuild.choose!(root, version, force_source?, RustlerPrecompiled.target())

  # The library reads its configuration through this module while it is being loaded.
  require Vortex.RuntimeConfig

  use RustlerPrecompiled,
    otp_app: :vortex,
    crate: "vortex_nif",
    base_url: base_url,
    version: version,
    nif_versions: [Vortex.NativeBuild.nif_version()],
    targets: Vortex.NativeBuild.targets(),
    force_build: build == :source,
    mode: build_mode,
    load_data_fun: {Vortex.RuntimeConfig, :load_data}

  def arrow_values(_array, _limit), do: :erlang.nif_error(:nif_not_loaded)
  def reference_submit(_path, _owner, _observer, _timeout), do: :erlang.nif_error(:nif_not_loaded)
  def reference_ids(_array), do: :erlang.nif_error(:nif_not_loaded)
  def job_cancel(_job), do: :erlang.nif_error(:nif_not_loaded)
  def job_abandon(_job), do: :erlang.nif_error(:nif_not_loaded)
  def prefetch_workers(), do: :erlang.nif_error(:nif_not_loaded)
  def active_jobs(), do: :erlang.nif_error(:nif_not_loaded)
  def runtime_limits(), do: :erlang.nif_error(:nif_not_loaded)
  def limiter_new(_capacity, _max_queued), do: :erlang.nif_error(:nif_not_loaded)
  def limiter_stats(_limiter), do: :erlang.nif_error(:nif_not_loaded)
  def limiter_acquire(_limiter, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)
  def permit_release(_permit), do: :erlang.nif_error(:nif_not_loaded)
  def runtime_stats(), do: :erlang.nif_error(:nif_not_loaded)
  def file_open_path(_path, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)
  def file_open_buffer(_bytes, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)
  def file_open_buffer_sync(_bytes), do: :erlang.nif_error(:nif_not_loaded)
  def file_info(_file), do: :erlang.nif_error(:nif_not_loaded)
  def file_metadata(_file, _max_bytes, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)
  def file_close(_file), do: :erlang.nif_error(:nif_not_loaded)
  def file_count_unfiltered(_file, _range, _limit), do: :erlang.nif_error(:nif_not_loaded)
  def array_from_list(_values, _dtype), do: :erlang.nif_error(:nif_not_loaded)
  def array_from_columns(_columns), do: :erlang.nif_error(:nif_not_loaded)

  def array_from_rows(_rows, _schema, _missing_nil, _tighten),
    do: :erlang.nif_error(:nif_not_loaded)

  def array_infer(_values), do: :erlang.nif_error(:nif_not_loaded)
  def array_infer_keys(_rows, _keys), do: :erlang.nif_error(:nif_not_loaded)
  def array_infer_rows(_rows, _gaps), do: :erlang.nif_error(:nif_not_loaded)
  def folder_files(_folder), do: :erlang.nif_error(:nif_not_loaded)
  def array_buffer(_arrays, _fill, _limits), do: :erlang.nif_error(:nif_not_loaded)
  def array_from_buffer(_data, _validity, _dtype), do: :erlang.nif_error(:nif_not_loaded)

  def array_from_text(_data, _offsets, _validity, _dtype),
    do: :erlang.nif_error(:nif_not_loaded)

  def array_info(_array), do: :erlang.nif_error(:nif_not_loaded)
  def array_at(_array, _index, _budget, _uuid_text), do: :erlang.nif_error(:nif_not_loaded)
  def array_values(_array, _limits, _structs, _keys), do: :erlang.nif_error(:nif_not_loaded)

  def array_columns(_array, _columns, _limits, _structs),
    do: :erlang.nif_error(:nif_not_loaded)

  def writer_open(_path, _schema, _settings), do: :erlang.nif_error(:nif_not_loaded)
  def writer_append(_writer, _array, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)
  def writer_finish(_writer, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)
  def writer_abort(_writer), do: :erlang.nif_error(:nif_not_loaded)
  def writer_policies(), do: :erlang.nif_error(:nif_not_loaded)
  def writer_state(_writer), do: :erlang.nif_error(:nif_not_loaded)
  def test_barrier_arm(_stage, _observer), do: :erlang.nif_error(:nif_not_loaded)
  def test_barrier_release(_gate), do: :erlang.nif_error(:nif_not_loaded)
  def test_barrier_reset(), do: :erlang.nif_error(:nif_not_loaded)
  def test_fault_arm(_fault), do: :erlang.nif_error(:nif_not_loaded)
  def test_fault_reset(), do: :erlang.nif_error(:nif_not_loaded)
  def array_to_binary(_array, _policy, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)

  def scan_compile(_file, _filter, _projection, _range, _limit),
    do: :erlang.nif_error(:nif_not_loaded)

  def scan_dtype(_plan), do: :erlang.nif_error(:nif_not_loaded)
  def scan_collect(_plan, _limits, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)
  def scan_reduce(_plan, _operation, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)

  def scan_group(_plan, _keys, _aggregates, _limits, _owner, _timeout),
    do: :erlang.nif_error(:nif_not_loaded)

  def groups_merge(_into, _part, _left), do: :erlang.nif_error(:nif_not_loaded)
  def groups_finish(_part, _names, _left), do: :erlang.nif_error(:nif_not_loaded)

  def array_group(_array, _keys, _aggregates, _limits),
    do: :erlang.nif_error(:nif_not_loaded)

  def array_split(_keys, _rows, _max_groups), do: :erlang.nif_error(:nif_not_loaded)

  def array_sort(_array, _keys, _descending, _count, _left),
    do: :erlang.nif_error(:nif_not_loaded)

  def scan_count(_plan, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)

  def selection_prepare(_file, _indices, _limits),
    do: :erlang.nif_error(:nif_not_loaded)

  def file_take_prepared(_file, _selection, _limits, _owner, _timeout),
    do: :erlang.nif_error(:nif_not_loaded)

  def file_take(_file, _indices, _limits, _owner, _timeout),
    do: :erlang.nif_error(:nif_not_loaded)

  def cursor_open(_plan, _batch_size, _max_bytes, _prefetch),
    do: :erlang.nif_error(:nif_not_loaded)

  def cursor_next(_cursor, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)
  def cursor_ready(_cursor), do: :erlang.nif_error(:nif_not_loaded)
  def cursor_stop(_cursor, _close), do: :erlang.nif_error(:nif_not_loaded)
  def ipc_decoder_open(_strict), do: :erlang.nif_error(:nif_not_loaded)
  def ipc_decoder_feed(_handle, _data), do: :erlang.nif_error(:nif_not_loaded)
  def ipc_decoder_finish(_handle), do: :erlang.nif_error(:nif_not_loaded)
  def array_concat(_schema, _chunks, _limits), do: :erlang.nif_error(:nif_not_loaded)

  def ipc_encoder_open(_array, _plan, _max_bytes, _compression),
    do: :erlang.nif_error(:nif_not_loaded)

  def ipc_encoder_push(_handle, _array), do: :erlang.nif_error(:nif_not_loaded)
  def ipc_encoder_finish(_handle), do: :erlang.nif_error(:nif_not_loaded)
  def ipc_file_decode(_bytes, _strict, _limits), do: :erlang.nif_error(:nif_not_loaded)

  def ipc_file_write(_array, _path, _max_bytes, _overwrite, _compression),
    do: :erlang.nif_error(:nif_not_loaded)

  def array_transform(_array, _operation), do: :erlang.nif_error(:nif_not_loaded)
  def array_compute(_array, _expression), do: :erlang.nif_error(:nif_not_loaded)
  def array_field(_array, _name), do: :erlang.nif_error(:nif_not_loaded)
  def array_slice(_array, _offset, _count), do: :erlang.nif_error(:nif_not_loaded)
  def array_take(_array, _indices, _limits), do: :erlang.nif_error(:nif_not_loaded)
  def array_filter(_array, _mask), do: :erlang.nif_error(:nif_not_loaded)
  def array_filter_by(_array, _predicate), do: :erlang.nif_error(:nif_not_loaded)
  def array_in_order(_keys, _descending, _strict), do: :erlang.nif_error(:nif_not_loaded)
  def array_search(_array, _value, _after), do: :erlang.nif_error(:nif_not_loaded)

  def scan_top(_plan, _limits, _descending, _shared, _owner, _timeout),
    do: :erlang.nif_error(:nif_not_loaded)

  def top_shared(_descending), do: :erlang.nif_error(:nif_not_loaded)
  def top_merge(_into, _part, _shared, _left), do: :erlang.nif_error(:nif_not_loaded)
  def top_finish(_part, _left), do: :erlang.nif_error(:nif_not_loaded)
  def take_panics(), do: :erlang.nif_error(:nif_not_loaded)
  def array_reduce(_array, _operation), do: :erlang.nif_error(:nif_not_loaded)
  def array_stats(_array), do: :erlang.nif_error(:nif_not_loaded)
  def array_tree(_array, _max_depth, _max_nodes), do: :erlang.nif_error(:nif_not_loaded)
  def array_extension_storage(_array), do: :erlang.nif_error(:nif_not_loaded)
  def array_extension_wrap(_array, _dtype), do: :erlang.nif_error(:nif_not_loaded)
  def file_layout(_file, _max_depth, _max_nodes), do: :erlang.nif_error(:nif_not_loaded)
  def vortex_ipc_decoder_open(_max_message_bytes), do: :erlang.nif_error(:nif_not_loaded)
  def vortex_ipc_decoder_feed(_decoder, _bytes), do: :erlang.nif_error(:nif_not_loaded)
  def vortex_ipc_decoder_finish(_decoder), do: :erlang.nif_error(:nif_not_loaded)
  def vortex_ipc_encode_dtype(_array, _plan), do: :erlang.nif_error(:nif_not_loaded)
  def vortex_ipc_encode_array(_array), do: :erlang.nif_error(:nif_not_loaded)
  def expr_to_upstream(_expression, _scope), do: :erlang.nif_error(:nif_not_loaded)
  def arrow_fidelity(_dtype), do: :erlang.nif_error(:nif_not_loaded)

  def storage_new(_endpoint, _allow_http, _timeout_ms, _cache_bytes, _s3, _headers),
    do: :erlang.nif_error(:nif_not_loaded)

  def storage_stats(_storage), do: :erlang.nif_error(:nif_not_loaded)
  def storage_credentials(_storage, _credentials), do: :erlang.nif_error(:nif_not_loaded)
  def storage_close(_storage), do: :erlang.nif_error(:nif_not_loaded)
  def file_open_object(_storage, _key, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)

  def storage_write(_storage, _key, _array, _settings, _owner, _timeout),
    do: :erlang.nif_error(:nif_not_loaded)

  def storage_stage(_storage, _key, _staging_dir), do: :erlang.nif_error(:nif_not_loaded)
  def storage_stage_close(_stage), do: :erlang.nif_error(:nif_not_loaded)
  def storage_cleanup_staging(_dir), do: :erlang.nif_error(:nif_not_loaded)

  def storage_list(_storage, _prefix, _max_objects, _owner, _timeout),
    do: :erlang.nif_error(:nif_not_loaded)

  def storage_delete(_storage, _key, _owner, _timeout), do: :erlang.nif_error(:nif_not_loaded)

  def storage_publish_stage(_storage, _key, _staged, _settings, _owner, _timeout),
    do: :erlang.nif_error(:nif_not_loaded)

  def storage_reconcile(_storage, _key, _write_id, _owner, _timeout),
    do: :erlang.nif_error(:nif_not_loaded)
end
