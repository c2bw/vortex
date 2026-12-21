Code.require_file("e7.exs", __DIR__)

defmodule VortexExample.Archive do
  alias Vortex.Array

  @schema [{"id", :u64}, {"failed", :bool}, {"duration_ms", :u32}]

  def batch(indices) do
    Array.from_columns!(
      [
        {"id", indices},
        {"failed", Enum.map(indices, &(rem(&1, 100) == 0))},
        {"duration_ms", Enum.map(indices, &rem(&1, 600))}
      ],
      schema: @schema
    )
  end

  def create!(path, count) do
    batches = 0..(count - 1) |> Stream.chunk_every(8192) |> Stream.map(&batch/1)
    {:ok, _} = Vortex.Writer.write_stream(path, batches, schema: @schema)
    path
  end

  def summary(path) do
    import Vortex.Expr

    Vortex.with_file!(path, fn file ->
      plan =
        file
        |> Vortex.scan()
        |> Vortex.filter(eq(col("failed"), lit(true, :bool)))
        |> Vortex.select(["id", "duration_ms"])

      {count, first, last} =
        plan
        |> Vortex.stream!()
        |> Enum.reduce({0, nil, nil}, fn batch, {count, first, _last} ->
          rows = Array.length(batch)
          column = Array.child!(batch, "id")
          {count + rows, first || Array.at!(column, 0), Array.at!(column, rows - 1)}
        end)

      %{failures: count, first: first, last: last}
    end)
  end
end

defmodule VortexExample.Router do
  use Phoenix.Router
  get("/archive", VortexExample.Controller, :summary)
end

defmodule VortexExample.Controller do
  use Phoenix.Controller, formats: [:json]

  def summary(conn, _params) do
    path = Application.fetch_env!(:vortex_example, :archive_path)
    json(conn, VortexExample.Archive.summary(path))
  end
end

defmodule VortexExample.Endpoint do
  use Phoenix.Endpoint, otp_app: :vortex_example
  plug(VortexExample.Router)
end

path = System.get_env("VORTEX_EXAMPLE_FILE", "telemetry.vortex")
count = if System.get_env("VORTEX_MILLION"), do: 1_000_003, else: 1003
VortexExample.Archive.create!(path, count)
summary = VortexExample.Archive.summary(path)
expected = div(count - 1, 100) + 1
^expected = summary.failures
0 = summary.first
IO.inspect(summary, label: "archive summary")

# E7 through the Phoenix route: the controller reads the shared fixture on each request.
fixture = VortexExample.E7.fixture!(VortexExample.E7.dir())
Application.put_env(:vortex_example, :archive_path, fixture)
Application.put_env(:phoenix, :json_library, Jason)
port = String.to_integer(System.get_env("VORTEX_PORT", "0"))

Application.put_env(:vortex_example, VortexExample.Endpoint,
  adapter: Bandit.PhoenixAdapter,
  http: [ip: {127, 0, 0, 1}, port: port],
  server: true,
  url: [host: "localhost"],
  secret_key_base: String.duplicate("local-example-", 5)
)

{:ok, _} = VortexExample.Endpoint.start_link()
{:ok, {_, bound}} = VortexExample.Endpoint.server_info(:http)
url = ~c"http://127.0.0.1:#{bound}/archive"
{:ok, {{_, 200, _}, headers, body}} = :httpc.request(:get, {url, []}, [timeout: 60_000], [])
true = Enum.any?(headers, fn {k, v} -> k == ~c"content-type" and List.starts_with?(v, ~c"application/json") end)
%{"failures" => 10_001, "first" => 0, "last" => 1_000_000} = Jason.decode!(body)
IO.puts("E7 Phoenix route via local: 10001 failures, IDs 0..1000000 over HTTP JSON")

# Output escaping: a value with markup is JSON-encoded, never interpolated into HTML.
"\"<script>\"" = Jason.encode!("<script>")
VortexExample.E7.report("phoenix")

if System.get_env("VORTEX_SERVE") do
  IO.puts("Serving #{url}")
  Process.sleep(:infinity)
end
