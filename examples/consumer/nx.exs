Code.require_file("e7.exs", __DIR__)

alias Vortex.Array
alias VortexExample.E7

# Nullable tensors: the default policy refuses nulls; :mask returns a validity tensor and
# {:replace, value} substitutes. Fixed-size lists become a matrix.
nullable = Array.from_list!([1.5, nil, -0.0], dtype: {:nullable, :f32})
{:error, %Vortex.Error{code: :schema_mismatch}} = Vortex.Nx.to_tensor(nullable)
{:ok, {values, mask}} = Vortex.Nx.to_tensor(nullable, nulls: :mask)
[1.5, +0.0, -0.0] = Nx.to_flat_list(values)
[1, 0, 1] = Nx.to_flat_list(mask)
{:ok, replaced} = Vortex.Nx.to_tensor(nullable, nulls: {:replace, 9})
[1.5, 9.0, -0.0] = Nx.to_flat_list(replaced)

lists = Array.from_list!([[1, 2], nil], dtype: {:nullable, {:fixed_size_list, :i16, 2}})
{:ok, {matrix, matrix_mask}} = Vortex.Nx.to_tensor(lists, nulls: :mask)
{2, 2} = Nx.shape(matrix)
[[1, 1], [0, 0]] = Nx.to_list(matrix_mask)
IO.puts("Nullable tensors: raise by default, mask and replace verified")

# E7: Nx batches of 4,096 rows. 10,001 rows leave a final uneven batch of 1,809 rows,
# kept by default, dropped with final: :drop, or padded with a row mask.
fixture = E7.fixture!(E7.dir())

E7.each_route(fixture, fn route, file ->
  shapes =
    file
    |> E7.plan()
    |> Vortex.Nx.to_batches!(columns: ["id"], batch_size: 4096)
    |> Enum.map(fn tensor ->
      {Nx.shape(tensor), Nx.to_number(tensor[0]), Nx.to_number(tensor[-1])}
    end)

  [{{4096}, 0, _}, {{4096}, _, _}, {{1809}, _, 1_000_000}] = shapes

  durations =
    file
    |> E7.plan()
    |> Vortex.Nx.to_batches!(columns: ["duration_ms"], batch_size: 4096)
    |> Enum.reduce(0, &(&2 + Nx.to_number(Nx.sum(&1))))

  E7.check!(route, "Nx batches", %{
    count: shapes |> Enum.map(fn {{n}, _, _} -> n end) |> Enum.sum(),
    first: shapes |> hd() |> elem(1),
    last: shapes |> List.last() |> elem(2),
    duration_sum: durations
  })

  [_, _] =
    file |> E7.plan() |> Vortex.Nx.to_batches!(columns: ["id"], batch_size: 4096, final: :drop) |> Enum.to_list()

  %{data: padded, row_mask: row_mask} =
    file
    |> E7.plan()
    |> Vortex.Nx.to_batches!(columns: ["id"], batch_size: 4096, final: {:pad, 0})
    |> Enum.at(2)

  {4096} = Nx.shape(padded)
  1809 = row_mask |> Nx.sum() |> Nx.to_number()
end)

mixed =
  Vortex.with_file!(fixture, fn file ->
    try do
      file |> E7.plan() |> Vortex.Nx.to_batches!(columns: ["id", "duration_ms"]) |> Enum.to_list()
    rescue
      error in Vortex.Error -> error.code
    end
  end)

:schema_mismatch = mixed
IO.puts("Nx refuses a matrix of mixed column types (u64, u32) with schema_mismatch")
E7.report("nx")
