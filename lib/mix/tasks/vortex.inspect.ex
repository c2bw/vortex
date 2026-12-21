defmodule Mix.Tasks.Vortex.Inspect do
  use Mix.Task

  @shortdoc "Shows a Vortex file's schema and row count"

  @moduledoc """
  Inspects cached metadata from a local Vortex file.

      mix vortex.inspect PATH [--json]
  """

  @impl true
  def run(args) do
    {opts, paths, invalid} = OptionParser.parse(args, strict: [json: :boolean])

    case {paths, invalid} do
      {[path], []} ->
        Mix.Task.run("app.start")

        case Vortex.open(path) do
          {:ok, file} ->
            try do
              show(file, opts[:json])
            after
              Vortex.close(file)
            end

          {:error, error} ->
            Mix.raise(Exception.message(error))
        end

      _ ->
        Mix.raise("Usage: mix vortex.inspect PATH [--json]")
    end
  end

  defp show(file, true) do
    report = %{row_count: Vortex.row_count(file), schema: encode_schema(file.dtype)}
    Mix.shell().info(Jason.encode!(report))
  end

  defp show(file, _) do
    Mix.shell().info("Rows #{Vortex.row_count(file)}")
    Mix.shell().info(Kernel.inspect(Vortex.schema(file), pretty: true, limit: 100))
  end

  defp encode_schema({:struct, fields}) do
    %{
      type: :struct,
      fields: Enum.map(fields, fn {name, dtype} -> %{name: name, dtype: encode_schema(dtype)} end)
    }
  end

  defp encode_schema({:nullable, dtype}), do: %{nullable: true, dtype: encode_schema(dtype)}
  defp encode_schema({:list, dtype}), do: %{type: :list, element: encode_schema(dtype)}

  defp encode_schema({:fixed_size_list, dtype, width}),
    do: %{type: :fixed_size_list, element: encode_schema(dtype), width: width}

  defp encode_schema({:unsupported_type, description}),
    do: %{type: :unsupported, description: description}

  defp encode_schema({:decimal, precision, scale}),
    do: %{type: :decimal, precision: precision, scale: scale}

  defp encode_schema({:timestamp, unit, zone}),
    do: %{type: :timestamp, unit: unit, timezone: zone}

  defp encode_schema({type, unit}) when type in [:date, :time, :duration],
    do: %{type: type, unit: unit}

  defp encode_schema({:extension, id, _metadata, dtype}),
    do: %{type: :extension, id: id, storage: encode_schema(dtype)}

  defp encode_schema(dtype), do: dtype
end
