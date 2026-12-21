Code.require_file("e7.exs", __DIR__)

alias VortexExample.E7

array = Vortex.Array.from_columns!([{"id", [1, 2, 3]}])
rendered = array |> Vortex.Kino.render() |> Kino.Render.to_livebook()
true = is_map(rendered)

# Tables are readable by Kino itself.
%Kino.JS.Live{} = Kino.DataTable.new(array)

# Kino colors terminal output with ANSI codes; strip Kino's own colors before matching.
terminal = fn kino ->
  %{type: :terminal_text, text: text} = Kino.Render.to_livebook(kino)
  text
end

text = fn kino -> Regex.replace(~r/\e\[[0-9;]*m/, terminal.(kino), "") end

# Output escaping: markup and terminal control bytes in values are rendered as inspected
# Elixir strings, never as raw HTML or raw escape sequences.
hostile = "<script>alert(1)</script>\e[31mred\e[0m"
values = Vortex.Array.from_columns!([{"note", [hostile]}], schema: [{"note", :utf8}])
dir = E7.dir()
notes = Path.join(dir, "notes-#{System.unique_integer([:positive])}.vortex")
:ok = Vortex.write(notes, values)
System.at_exit(fn _ -> File.rm(notes) end)

raw = terminal.(Vortex.with_file!(notes, &Vortex.Kino.preview(&1, rows: 5)))
# The value's escape byte is shown as the two characters \e, never emitted raw; the
# markup stays inside a quoted string in a terminal_text output, which Livebook does not
# interpret as HTML.
false = String.contains?(raw, <<27, "[31mred">>)
true = String.contains?(raw, "\\e[31mred")
true = String.contains?(raw, "<script>alert(1)</script>")
IO.puts("Kino output escaping: markup is quoted, escape bytes are not emitted")

# Bounded preview and disposal on the E7 fixture.
fixture = E7.fixture!(dir)

E7.each_route(fixture, fn route, file ->
  shown = text.(Vortex.Kino.preview(E7.plan(file), rows: 3))
  true = String.contains?(shown, ~s("id" => 0)) and String.contains?(shown, ~s("id" => 200))
  false = String.contains?(shown, ~s("id" => 300))

  metadata = text.(Vortex.Kino.render(file))
  true = String.contains?(metadata, "1000003")
  IO.puts("Kino bounded preview via #{route}: 3 of 10001 rows; file render uses cached footer metadata")
end)

try do
  Vortex.Kino.preview(Vortex.open!(fixture), rows: 1001)
  raise "unbounded preview accepted"
rescue
  ArgumentError -> :ok
end

# Disposal: a notebook cell's file is closed when the cell finishes; later renders of the
# closed handle report a typed error instead of crashing or reading freed memory.
file = Vortex.open!(fixture)
:ok = Vortex.close(file)
closed = text.(Vortex.Kino.preview(file, rows: 3))
true = String.contains?(closed, ":error")
before = Vortex.Runtime.stats().active_jobs

owner =
  spawn(fn ->
    file = Vortex.open!(fixture)
    _ = Vortex.Kino.preview(file, rows: 3)
    send(:erlang.whereis(:kino_consumer), :rendered)
    Process.sleep(:infinity)
  end)

Process.register(self(), :kino_consumer)

receive do
  :rendered -> Process.exit(owner, :kill)
after
  30_000 -> raise "render timed out"
end

Process.sleep(200)
^before = Vortex.Runtime.stats().active_jobs
IO.puts("Kino disposal: closed handles render a typed error; a killed cell owner leaves no native jobs")
E7.report("kino")
