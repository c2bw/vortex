modules = [
  Vortex,
  Vortex.Array,
  Vortex.Arrow,
  Vortex.ArrowView,
  Vortex.Codec,
  Vortex.Cursor,
  Vortex.DType,
  Vortex.Dataset,
  Vortex.Error,
  Vortex.Explorer,
  Vortex.Expr,
  Vortex.File,
  Vortex.IPC,
  Vortex.Kino,
  Vortex.Nx,
  Vortex.Runtime,
  Vortex.Scan,
  Vortex.Session,
  Vortex.Storage,
  Vortex.Telemetry,
  Vortex.Writer
]

entries =
  for module <- modules, reduce: [] do
    acc ->
      {:docs_v1, _, _, _, _, _, docs} = Code.fetch_docs(module)

      {:ok, specs} =
        case Code.Typespec.fetch_specs(module) do
          :error -> {:ok, []}
          specs -> specs
        end

      functions =
        for {{:function, name, arity}, _, signatures, %{"en" => documentation}, _} <- docs do
          specs =
            specs
            |> Map.new()
            |> Map.get({name, arity}, [])
            |> List.flatten()
            |> Enum.map(&(Code.Typespec.spec_to_quoted(name, &1) |> Macro.to_string()))

          %{
            module: inspect(module),
            name: name,
            arity: arity,
            signatures: signatures,
            specs: specs,
            documentation: documentation
          }
        end

      functions ++ acc
  end

missing_specs = Enum.filter(entries, &(&1.specs == []))

if missing_specs != [] do
  names = Enum.map_join(missing_specs, ", ", &"#{&1.module}.#{&1.name}/#{&1.arity}")
  raise("public functions missing @spec: #{names}")
end

manifest = entries |> Enum.sort_by(&{&1.module, &1.name, &1.arity}) |> Jason.encode!(pretty: true)
path = "guides/api_inventory.json"

if "--check" in System.argv() do
  unless File.read!(path) == manifest <> "\n", do: raise("public API inventory is stale")
else
  File.write!(path, manifest <> "\n")
end
