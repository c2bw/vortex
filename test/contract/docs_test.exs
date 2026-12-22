defmodule Vortex.DocsTest do
  # Changes the working directory, which the whole VM shares.
  use ExUnit.Case, async: false

  # Runs the code of the user documentation in reading order. The matches in it are the checks.
  for {path, least} <- [
        {"README.md", 3},
        {"guides/getting_started.md", 3},
        {"guides/errors.md", 1},
        {"guides/experimental.md", 2}
      ] do
    @tag :tmp_dir
    test "#{path} runs as written", %{tmp_dir: dir} do
      code =
        ~r/```elixir\n(.*?)```/s
        |> Regex.scan(File.read!(unquote(path)), capture: :all_but_first)
        |> List.flatten()
        |> Enum.reject(&(&1 =~ ~s({:vortex, "~>) or &1 =~ "objects.example.com"))

      assert length(code) >= unquote(least)

      ExUnit.CaptureIO.capture_io(fn ->
        ExUnit.CaptureIO.capture_io(:stderr, fn ->
          File.cd!(dir, fn ->
            code |> Enum.join("\n") |> Code.eval_string([], file: unquote(path))
          end)
        end)
      end)
    end
  end

  test "the error reference has every code, and no other" do
    documented =
      Regex.scan(~r/^\| `:(\w+)`/m, File.read!("guides/errors.md"), capture: :all_but_first)

    assert documented |> List.flatten() |> Enum.sort() ==
             Enum.sort(Enum.map(Vortex.Error.codes(), &to_string/1))
  end

  test "the documented version is the package version" do
    %{major: major, minor: minor} = Version.parse!(Mix.Project.config()[:version])

    for path <- ["README.md", "guides/getting_started.md", "livebooks/vortex.livemd"] do
      assert File.read!(path) =~ ~s({:vortex, "~> #{major}.#{minor}.0"})
    end
  end
end
