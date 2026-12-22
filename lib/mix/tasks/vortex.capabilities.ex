defmodule Mix.Tasks.Vortex.Capabilities do
  use Mix.Task

  @shortdoc "Checks or renders the Vortex capability matrix"

  @moduledoc """
  Generates the capability guide or checks that it matches the locked matrix.

      mix vortex.capabilities
      mix vortex.capabilities --check
      mix vortex.capabilities --check --release

  Every run verifies that:

    * the Vortex, Arrow Rust and Python pins match `Cargo.lock` and
      `scripts/fixtures-requirements.txt`;
    * every binding named by an implemented entry is a public module or an exported function;
    * every public function belongs to an entry, except raising variants;
    * every entry has one of the stability classes that the compatibility guide defines;
    * every advertised type constructs a native array under the compiled engine;
    * every implemented entry names a test file containing its test identifier;
    * every upstream Tier 0–2 capability maps to known entries.

  `--release` additionally fails while any upstream Tier 0–2 capability, or any entry
  of class `upstream`, is not implemented.
  """

  @manifest "priv/capabilities.json"
  @guide "guides/capabilities.md"

  @stability %{
    "implemented" => ~w(stable preview experimental),
    "pending" => ~w(unsupported deferred internal-only)
  }

  @type_probes %{
    "null" => [:null],
    "bool" => [:bool],
    "i8/i16/i32/i64" => [:i8, :i16, :i32, :i64],
    "u8/u16/u32/u64" => [:u8, :u16, :u32, :u64],
    "f16/f32/f64" => [:f16, :f32, :f64],
    "utf8" => [:utf8],
    "binary" => [:binary],
    "struct" => [{:struct, [{"a", :i32}]}],
    "list" => [{:list, :i32}],
    "fixed-size list" => [{:fixed_size_list, :i32, 2}],
    "decimal" => [{:decimal, 10, 2}, {:decimal, 76, 0}],
    "temporal" => [{:timestamp, :us, "UTC"}, {:date, :days}],
    "extension" => [{:extension, "vortex.capabilities.probe", nil, :i32}]
  }

  @impl true
  def run(args) do
    Mix.Task.run("app.start")
    matrix = @manifest |> File.read!() |> Jason.decode!()
    check!(matrix)
    rendered = render(matrix)

    case args do
      [] ->
        File.write!(@guide, rendered)

      ["--check"] ->
        check_guide!(rendered)

      ["--check", "--release"] ->
        check_guide!(rendered)
        release!(matrix)

      _ ->
        Mix.raise("Usage: mix vortex.capabilities [--check [--release]]")
    end
  end

  defp check_guide!(rendered) do
    unless File.read!(@guide) == rendered, do: Mix.raise("Capability guide is stale")
  end

  defp check!(%{"format_version" => 2, "capabilities" => entries} = matrix) do
    pins!(matrix)
    ids = Enum.map(entries, &Map.fetch!(&1, "id"))
    unless Enum.uniq(ids) == ids, do: Mix.raise("Capability matrix contains duplicate IDs")

    for %{"id" => id, "status" => status, "stability" => stability} <- entries,
        stability not in @stability[status],
        do: Mix.raise("Capability #{id} has the wrong stability #{stability}")

    covered!(entries)

    Enum.each(entries, fn
      %{"status" => "implemented", "tested_by" => %{"path" => path, "id" => test}} = entry ->
        unless String.contains?(File.read!(path), test),
          do: Mix.raise("Missing capability evidence for #{test}")

        bindings!(entry)
        types!(entry)

        unless entry["execution"] in ["native", "fallback"] and is_binary(entry["inputs"]) and
                 is_binary(entry["outputs"]),
               do: Mix.raise("Incomplete capability entry #{entry["id"]}")

      %{"status" => "pending", "limitations" => [_ | _]} ->
        :ok

      entry ->
        Mix.raise("Incomplete capability entry #{entry["id"]}")
    end)

    for %{"name" => name, "capabilities" => required} <- matrix["upstream_tiers"],
        id <- required,
        id not in ids,
        do: Mix.raise("Upstream capability #{name} references unknown entry #{id}")
  end

  defp check!(_), do: Mix.raise("Unsupported capability matrix format")

  defp pins!(matrix) do
    cargo = File.read!("native/vortex_nif/Cargo.lock")

    locked = fn name ->
      Regex.run(~r/\[\[package\]\]\nname = "#{name}"\nversion = "([^"]+)"/, cargo,
        capture: :all_but_first
      )
    end

    unless locked.("vortex") == [matrix["upstream"]],
      do: Mix.raise("Capability matrix does not match the locked vortex crate")

    unless locked.("arrow-ipc") == [matrix["arrow_rust"]],
      do: Mix.raise("Capability matrix does not match the locked arrow-ipc crate")

    requirements = File.read!("scripts/fixtures-requirements.txt")

    unless String.contains?(requirements, matrix["python"] <> "\n"),
      do: Mix.raise("Capability matrix Python pin is stale")
  end

  # Every public function belongs to an entry, by itself or with its whole module.
  defp covered!(entries) do
    bound =
      for %{"binding" => binding} when is_binary(binding) <- entries,
          reference <- String.split(binding, ", "),
          into: MapSet.new(),
          do: reference |> String.split("/") |> hd() |> String.trim_trailing("!")

    {:ok, modules} = :application.get_key(:vortex, :modules)

    # Structs of queries and errors, whose functions are those of Elixir's protocols.
    missing =
      for module <- modules,
          {:docs_v1, _, _, _, %{}, _, docs} <- [Code.fetch_docs(module)],
          {{kind, name, arity}, _, _, %{}, _} when kind in [:function, :macro] <- docs,
          name = name |> to_string() |> String.trim_trailing("!"),
          inspect(module) not in bound and "#{inspect(module)}.#{name}" not in bound,
          not String.starts_with?(inspect(module), "Mix.Tasks"),
          do: "#{inspect(module)}.#{name}/#{arity}"

    if missing != [],
      do: Mix.raise("No capability names #{missing |> Enum.uniq() |> Enum.join(", ")}")
  end

  defp bindings!(%{"binding" => binding, "id" => id}) do
    for reference <- String.split(binding, ", ") do
      with false <- module?(reference),
           [_, module, function, arity] <-
             Regex.run(~r/\A(.+)\.([a-z0-9_!?]+)\/(\d+)\z/, reference),
           module = Module.concat([module]),
           {:module, _} <- Code.ensure_loaded(module),
           true <- exported?(module, String.to_atom(function), String.to_integer(arity)) do
        :ok
      else
        true -> :ok
        _ -> Mix.raise("Capability #{id} names a missing function #{reference}")
      end
    end
  end

  defp exported?(module, name, arity),
    do: function_exported?(module, name, arity) or macro_exported?(module, name, arity)

  defp module?(reference),
    do: reference =~ ~r/\A[A-Z][\w.]+\z/ and Code.ensure_loaded?(Module.concat([reference]))

  defp types!(%{"types" => types, "id" => id}) do
    for tag <- types do
      probes = Map.get(@type_probes, tag) || Mix.raise("Capability #{id} advertises #{tag}")

      for dtype <- probes do
        case Vortex.Array.from_list([], dtype: dtype) do
          {:ok, _} -> :ok
          _ -> Mix.raise("Capability #{id} advertises unsupported type #{inspect(dtype)}")
        end
      end
    end
  end

  defp types!(_), do: :ok

  defp release!(matrix) do
    status = Map.new(matrix["capabilities"], &{&1["id"], &1["status"]})

    missing =
      for(
        %{"name" => name, "capabilities" => ids} <- matrix["upstream_tiers"],
        id <- ids,
        status[id] != "implemented",
        do: "#{name} (#{id})"
      ) ++
        for(
          %{"class" => "upstream", "status" => s, "id" => id} <- matrix["capabilities"],
          s != "implemented",
          do: id
        )

    if missing != [],
      do: Mix.raise("Required capabilities are not implemented: #{Enum.join(missing, ", ")}")
  end

  defp render(matrix) do
    by_id = Map.new(matrix["capabilities"], &{&1["id"], &1})

    tiers =
      Enum.map(matrix["upstream_tiers"], fn %{
                                              "tier" => tier,
                                              "name" => name,
                                              "capabilities" => ids
                                            } ->
        states = ids |> Enum.map(&by_id[&1]["status"]) |> Enum.uniq()
        state = if states == ["implemented"], do: "implemented", else: "incomplete"
        "| #{tier} | #{name} | #{Enum.join(ids, ", ")} | #{state} |\n"
      end)

    section = fn class ->
      matrix["capabilities"]
      |> Enum.filter(&(&1["class"] == class))
      |> Enum.map(fn entry ->
        tier = entry["tier"] || "—"
        binding = entry["binding"] || "—"
        execution = entry["execution"] || "—"
        test = if t = entry["tested_by"], do: "#{t["path"]} (#{t["id"]})", else: "—"
        limits = Enum.join(entry["limitations"], ". ")

        "| #{entry["id"]} | #{tier} | #{entry["symbol"]} | #{binding} | #{execution} | " <>
          "#{entry["status"]} | #{entry["stability"]} | #{test} | #{limits} |\n"
      end)
    end

    head =
      "| Capability | Tier | Upstream symbol | Elixir API | Execution | State | Stability | Test | Limits |\n" <>
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n"

    IO.iodata_to_binary([
      "# Capability matrix\n\n",
      "Generated by mix vortex.capabilities from priv/capabilities.json.\n\n",
      "Pinned Vortex #{matrix["upstream"]}, Arrow Rust #{matrix["arrow_rust"]} and ",
      "#{matrix["python"]} for cross-language tests. Writer edition #{matrix["writer_edition"]}. ",
      "Services require their own configuration and credentials. ",
      "`Vortex.capabilities/0` returns this matrix at runtime.\n\n",
      "## Upstream binding tiers\n\n",
      "Required capabilities from [the upstream language binding guide](#{matrix["upstream_tiers_source"]}).\n\n",
      "Tier 0–2 describe the file, scan and array primitives exposed by this binding. ",
      "The Python dataset APIs and distributed query planning have separate scope. ",
      "The Arrow C bridge is internal. Tier 3 plugin authoring is deferred. This is not a claim ",
      "that every feature of the Python package exists here.\n\n",
      "The classes of stability are those of the [compatibility guide](compatibility.md): stable, ",
      "preview and experimental for what exists, and unsupported, deferred and internal-only for ",
      "what does not.\n\n",
      "| Tier | Upstream capability | Entries | State |\n| --- | --- | --- | --- |\n",
      tiers,
      "\n## Upstream capabilities\n\n",
      head,
      section.("upstream"),
      "\n## Storage services\n\n",
      head,
      section.("service"),
      "\n## Library extras\n\n",
      "These go beyond the upstream Tier 0–2 requirements and are tracked separately.\n\n",
      head,
      section.("extra"),
      "\n## Tier 3 plugins\n\n",
      head,
      section.("plugin")
    ])
  end
end
