defmodule Vortex.Kino do
  @moduledoc """
  Experimental Livebook rendering through Kino, whose output may change in any version.

  File rendering shows cached metadata. Fetching rows is explicit and
  bounded. Add Kino to the notebook's dependencies.

  Arrays that hold a table also work with `Kino.DataTable.new/1` directly.
  """

  alias Vortex.{Array, File, Options, Scan}
  @inspect Elixir.Kino.Inspect
  @layout Elixir.Kino.Layout

  @doc "Renders file metadata, a plan explanation, or an array's bounded encoding tree."
  @spec render(File.t() | Scan.t() | Array.t()) :: term()
  def render(resource) do
    ensure_kino!()

    case resource do
      %File{} = file ->
        inspect_kino(%{
          schema: Vortex.schema(file),
          rows: Vortex.row_count(file),
          source: file.source
        })

      %Scan{} = plan ->
        inspect_kino(Vortex.explain(plan))

      %Array{} = array ->
        apply(@layout, :tabs, [
          [
            {"Schema", inspect_kino(Array.dtype(array))},
            {"Encoding", inspect_kino(Array.tree(array))},
            {"Statistics", inspect_kino(Array.stats(array))}
          ]
        ])
    end
  end

  @doc "Builds a bounded explicit preview for a file or scan."
  @spec preview(File.t() | Scan.t(), keyword()) :: term()
  def preview(resource, opts \\ []) do
    ensure_kino!()
    opts = Options.validate!(opts, rows: 20, max_bytes: 1024 * 1024, timeout: 5_000)
    rows = Options.uint!(opts[:rows], :rows, 0, 1000)
    plan = if match?(%File{}, resource), do: Vortex.scan(resource), else: resource
    opts = Keyword.take(opts, [:max_bytes, :timeout])

    plan
    |> Vortex.limit(rows)
    |> Vortex.collect(opts)
    |> case do
      {:ok, array} ->
        inspect_kino(Array.to_list(array, max_rows: rows, max_bytes: opts[:max_bytes]))

      error ->
        inspect_kino(error)
    end
  end

  defp inspect_kino(term), do: apply(@inspect, :new, [term])

  defp ensure_kino! do
    unless Code.ensure_loaded?(@inspect),
      do:
        raise(
          Vortex.Error.new(:unsupported_operation, :kino, %{
            hint: "add :kino to your dependencies"
          })
        )
  end
end
