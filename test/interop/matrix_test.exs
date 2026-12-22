defmodule Vortex.InteropMatrixTest do
  use ExUnit.Case, async: false
  require Vortex
  alias Vortex.{Arrow, Error, Writer}

  @moduletag :interop
  @moduletag :tmp_dir
  @moduletag timeout: 300_000

  # `scripts/interop_matrix.py` writes the files, and compares what comes back.
  test "files and Arrow streams go through Elixir unchanged", %{tmp_dir: dir} do
    python!("produce", dir)
    back = Path.join(dir, "back")
    File.mkdir_p!(back)

    for path <- Path.wildcard(Path.join(dir, "*.vortex")) do
      array = Vortex.read!(path)
      write(Path.join(back, Path.basename(path) <> ".vortex"), array)
      stream(Path.join(back, Path.basename(path) <> ".arrows"), array, :none)
    end

    for path <- Path.wildcard(Path.join(dir, "*.arrows")) do
      array = path |> File.stream!(65_536) |> Arrow.from_ipc_stream!()
      name = Path.join(back, Path.basename(path))

      # Compressed the way it came, and written in the oldest edition when that has the types.
      compression =
        path
        |> Path.rootname()
        |> Path.extname()
        |> then(&%{".lz4" => :lz4, ".zstd" => :zstd}[&1])

      stream(name <> ".arrows", array, compression || :none)

      with {:error, %Error{}} <-
             Vortex.write(name <> ".vortex", array, edition: hd(Writer.options().editions)),
           do: write(name <> ".vortex", array)
    end

    file = Vortex.open!(Path.join(dir, "encodings.core2026.08.3.vortex"))

    stream(
      Path.join(back, "take.arrows"),
      Vortex.take!(file, [59_999, 0, 31_337, 31_337, 5]),
      :none
    )

    kept = Vortex.filter(file, Vortex.expr(category == "category 3" and prices < 500.0))
    stream(Path.join(back, "filter.arrows"), Vortex.collect!(kept), :none)

    python!("verify", dir)
  end

  # These pass through a stream only. No edition of the file format has durations or binaries of
  # a fixed size, and the library treats maps as opaque.
  defp write(path, array) do
    case Vortex.write(path, array) do
      :ok ->
        :ok

      {:error, %Error{code: :unsupported_type}} ->
        assert path =~ ~r/type-(map|duration_ms|fixed_binary_4)/
    end
  end

  defp stream(path, array, compression) do
    array |> Arrow.to_ipc_stream!(compression: compression) |> Enum.into(File.stream!(path))
  end

  defp python!(command, dir) do
    script = Path.expand("../../scripts/interop_matrix.py", __DIR__)

    {output, status} =
      System.cmd(System.fetch_env!("VORTEX_PYTHON"), [script, command, dir],
        stderr_to_stdout: true
      )

    IO.puts(output)
    assert status == 0, output
  end
end
