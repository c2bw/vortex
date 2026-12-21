defmodule VortexExample.MixProject do
  use Mix.Project

  # VORTEX_SOURCE points at an unpacked package (`mix hex.build --unpack`); the default is
  # this repository checkout.
  def project do
    profile = System.get_env("VORTEX_EXAMPLE", "core")
    source = System.get_env("VORTEX_SOURCE", "../..")

    [
      app: :vortex_example,
      version: "0.1.0",
      elixir: "~> 1.17",
      build_path: "_build/#{profile}",
      lockfile: "mix.#{profile}.lock",
      deps: [{:vortex, path: source} | adapter(profile)]
    ]
  end

  def application, do: [extra_applications: [:inets]]

  defp adapter("core"), do: []
  defp adapter("explorer"), do: [{:explorer, "~> 0.13"}]
  defp adapter("nx"), do: [{:nx, "~> 0.13"}]
  defp adapter("kino"), do: [{:kino, "~> 0.19"}]
  defp adapter("phoenix"), do: [{:phoenix, "~> 1.8"}, {:bandit, "~> 1.9"}, {:jason, "~> 1.4"}]
end
