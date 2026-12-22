defmodule VortexQualification do
  @moduledoc false

  def monotonic_ms, do: System.monotonic_time(:millisecond)

  def provenance do
    {revision, 0} = System.cmd("git", ["rev-parse", "HEAD"])
    {diff, 0} = System.cmd("git", ["diff", "--binary", "HEAD"])
    {rust, 0} = System.cmd("rustc", ["--version"])

    {files, 0} =
      System.cmd("git", ["ls-files", "-z", "--cached", "--others", "--exclude-standard"])

    inputs =
      files
      |> String.split(<<0>>, trim: true)
      |> Enum.uniq()
      |> Enum.filter(&executable_input?/1)
      |> Enum.filter(&File.regular?/1)
      |> Enum.sort()
      |> Map.new(&{&1, sha256_file(&1)})

    library = Path.join(to_string(:code.priv_dir(:vortex)), "native/vortex_nif.so")

    %{
      source_sha: String.trim(revision),
      tracked_diff_sha256: sha256(diff),
      executable_inputs_sha256: inputs |> Enum.sort() |> :erlang.term_to_binary() |> sha256(),
      library_sha256: sha256_file(library),
      mix_lock_sha256: sha256_file("mix.lock"),
      cargo_lock_sha256: sha256_file("native/vortex_nif/Cargo.lock"),
      elixir: System.version(),
      otp: System.otp_release(),
      rust: String.trim(rust),
      crates: crates(~w(vortex arrow-ipc rustler object_store libmimalloc-sys)),
      os: os(),
      cpu: linux_field("/proc/cpuinfo", "model name\t"),
      memory_total: linux_field("/proc/meminfo", "MemTotal"),
      memory_available: linux_field("/proc/meminfo", "MemAvailable"),
      architecture: to_string(:erlang.system_info(:system_architecture)),
      mix_env: Mix.env(),
      erl_flags: System.get_env("ERL_FLAGS"),
      rustflags: System.get_env("RUSTFLAGS"),
      native_mode: System.get_env("VORTEX_NATIVE_MODE"),
      schedulers: :erlang.system_info(:schedulers_online),
      dirty_cpu_schedulers: :erlang.system_info(:dirty_cpu_schedulers_online),
      cpu_allowed_list: linux_field("/proc/self/status", "Cpus_allowed_list"),
      cpu_max: read_optional("/sys/fs/cgroup/cpu.max"),
      memory_max: read_optional("/sys/fs/cgroup/memory.max")
    }
  end

  defp crates(names) do
    lock = File.read!("native/vortex_nif/Cargo.lock")

    for name <- names, into: %{} do
      [_, version] = Regex.run(~r/^name = "#{name}"\nversion = "([^"]+)"/m, lock)
      {name, version}
    end
  end

  defp os do
    {kernel, 0} = System.cmd("uname", ["-srm"])
    name = linux_field("/etc/os-release", "PRETTY_NAME", "=")
    Enum.join([String.trim(kernel) | List.wrap(name)], ", ")
  end

  defp executable_input?(path) do
    path in ["mix.exs", "mix.lock", "rust-toolchain.toml"] or String.starts_with?(path, "lib/") or
      String.starts_with?(path, "native/vortex_nif/src/") or
      path in [
        "native/vortex_nif/Cargo.toml",
        "native/vortex_nif/Cargo.lock",
        "priv/capabilities.json"
      ]
  end

  def sha256_file(path) do
    path
    |> File.stream!(1_048_576, [])
    |> Enum.reduce(:crypto.hash_init(:sha256), &:crypto.hash_update(&2, &1))
    |> :crypto.hash_final()
    |> Base.encode16(case: :lower)
  end

  defp sha256(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)

  defp read_optional(path) do
    case File.read(path) do
      {:ok, value} -> String.trim(value)
      {:error, _} -> nil
    end
  end

  defp linux_field(path, key, separator \\ ":") do
    pattern = ~r/^#{Regex.escape(key)}#{separator}\s*([^\n]+)$/m

    case Regex.run(pattern, read_optional(path) || "") do
      [_, value] -> value
      nil -> nil
    end
  end

  def memory do
    status = File.read!("/proc/self/status")
    smaps = read_optional("/proc/self/smaps_rollup") || ""
    fds = File.ls!("/proc/self/fd")

    %{
      rss_bytes: kb(smaps, "Rss") || kb(status, "VmRSS"),
      hwm_bytes: kb(status, "VmHWM"),
      pss_bytes: kb(smaps, "Pss"),
      anonymous_bytes: kb(smaps, "Anonymous"),
      private_dirty_bytes: kb(smaps, "Private_Dirty"),
      rss_file_bytes: kb(status, "RssFile"),
      beam_total_bytes: :erlang.memory(:total),
      beam_process_bytes: :erlang.memory(:processes),
      beam_binary_bytes: :erlang.memory(:binary),
      open_fds: length(fds),
      run_queue: :erlang.statistics(:run_queue),
      runtime: Vortex.Runtime.stats()
    }
  end

  defp kb(text, key) do
    case Regex.run(~r/^#{key}:\s+(\d+) kB$/m, text) do
      [_, value] -> String.to_integer(value) * 1024
      nil -> nil
    end
  end

  def median(values) do
    ordered = Enum.sort(values)
    size = length(ordered)
    (Enum.at(ordered, div(size - 1, 2)) + Enum.at(ordered, div(size, 2))) / 2
  end

  def rss_slope(samples) do
    points = Enum.map(samples, &{&1.elapsed_ms / 1000, &1.rss_bytes})

    case points do
      [_, _ | _] ->
        avg_x = Enum.sum(Enum.map(points, &elem(&1, 0))) / length(points)
        avg_y = Enum.sum(Enum.map(points, &elem(&1, 1))) / length(points)
        denominator = Enum.sum(for {x, _} <- points, do: (x - avg_x) ** 2)

        if denominator > 0,
          do: Enum.sum(for {x, y} <- points, do: (x - avg_x) * (y - avg_y)) / denominator

      _ ->
        nil
    end
  end

  def write_json(path, report) do
    File.mkdir_p!(Path.dirname(path))
    temp = path <> ".tmp"
    File.write!(temp, Jason.encode!(report, pretty: true) <> "\n")
    File.rename!(temp, path)
  end
end
