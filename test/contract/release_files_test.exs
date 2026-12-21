defmodule Vortex.ReleaseFilesTest do
  use ExUnit.Case, async: true

  alias Vortex.Array

  # Written by `scripts/release_fixtures.exs` of each version, and never changed after it.
  for folder <- Path.wildcard("test/fixtures/release/*") do
    test "files written by #{Path.basename(folder)} can be read" do
      {expected, _} = Code.eval_file(Path.join(unquote(folder), "expected.txt"))
      files = unquote(folder) |> Path.join("*.vortex") |> Path.wildcard()
      assert Enum.map(files, &Path.basename/1) == expected |> Map.keys() |> Enum.sort()

      for file <- files do
        {dtype, rows} = expected[Path.basename(file)]
        table = Vortex.read!(file)
        assert Array.dtype(table) == dtype
        assert Array.to_rows!(table) == rows
        assert Vortex.with_file!(file, &Vortex.metadata!/1) == %{"origin" => "test"}
      end
    end
  end
end
