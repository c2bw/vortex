defmodule Vortex.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    Supervisor.start_link(
      [{Task.Supervisor, name: Vortex.RequestSupervisor}],
      strategy: :one_for_one,
      name: Vortex.Supervisor
    )
  end
end
