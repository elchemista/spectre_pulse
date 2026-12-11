defmodule PulseExample.Stack do
  @moduledoc false
  use Spectre.Stack
  install(Spectre.Pulse, bind: [send: :send_research])
end

defmodule PulseExample.AnnaServer do
  @moduledoc false
  use Spectre.Server, tools: PulseExample.Stack

  @doc "Stages a governed Pulse send for the requested research topic."
  @spec handle_flow({:delegation, :delegate}, Spectre.Input.t(), Spectre.Context.t()) ::
          Spectre.Context.t()
  @impl Spectre.Server
  def handle_flow({:delegation, :delegate}, input, ctx) do
    topic = String.replace_prefix(input.text, "research:", "")

    pulse(
      ctx,
      {:send,
       %{
         to: "spectre://example/tao",
         act: :request,
         payload: %{type: "research.perform", data: topic}
       }},
      on_result: :sent
    )
  end

  @doc "Reports the delivery result after the local GAM decision."
  @spec handle_result(:sent, term(), Spectre.Context.t()) :: Spectre.Context.t()
  @impl Spectre.Server
  def handle_result(:sent, {:governed, %{outcome: %{status: :succeeded}}}, ctx),
    do: respond(ctx, "Pulse ha consegnato il messaggio.")

  def handle_result(:sent, {:governed, %{outcome: %{status: status}}}, ctx),
    do: respond(ctx, "Invio Pulse non completato (#{status}).")

  def handle_result(:sent, _result, ctx), do: respond(ctx, "Richiesta Pulse rifiutata.")
end

defmodule PulseExample.Anna do
  @moduledoc false
  use Spectre.Agent, stack: PulseExample.Stack, server: PulseExample.AnnaServer
  use Spectre.Pulse

  pulsing do
    identity("spectre://example/anna")
  end

  flow :delegation do
    on(:delegate, regex: ~r/^research:/)
  end
end

defmodule PulseExample.TaoServer do
  @moduledoc false
  use Spectre.Server

  @doc "Replies with the research topic and the sender authenticated by Pulse."
  @spec handle_flow({:inbox, :research}, Spectre.Input.t(), Spectre.Context.t()) ::
          Spectre.Context.t()
  @impl Spectre.Server
  def handle_flow({:inbox, :research}, input, ctx),
    do: respond(ctx, "Tao ha ricevuto da #{input.meta.pulse.from} il tema #{input.text}.")
end

defmodule PulseExample.Tao do
  @moduledoc false
  use Spectre.Agent, server: PulseExample.TaoServer
  use Spectre.Pulse

  pulsing do
    identity("spectre://example/tao")
  end

  flow :inbox do
    on(:research, pulse: "research.perform")
  end
end

defmodule PulseExample.Demo do
  @moduledoc "Runs a governed send between two local Spectre Servers."

  alias PulseExample.{Anna, Tao}
  alias Spectre.Pulse.Local
  alias Spectre.Server
  alias Spectre.Server.GAM.Managed

  @doc "Starts both agents, approves the send and checks the local delivery."
  @spec run() :: :ok
  def run do
    {:ok, tao} = Server.start_link(agent: Tao, consumer: self())
    {:ok, endpoint} = Local.subscribe(Tao, inbound: [agent_server: tao])

    {:ok, anna} =
      Server.start_link(
        agent: Anna,
        consumer: self(),
        gam: [operations: %{send_research: [confirm: true]}]
      )

    try do
      {:ok, interaction} = Server.input(anna, "research:nautical market")
      confirm(anna, interaction)
      "Pulse ha consegnato il messaggio." = reply(anna)
      IO.puts("2. Anna riceve la conferma di consegna locale.")

      "Tao ha ricevuto da spectre://example/anna il tema nautical market." = message = reply(tao)
      IO.puts("3. #{message}")
    after
      DynamicSupervisor.terminate_child(Spectre.Pulse.Local.Supervisor, endpoint)
      GenServer.stop(anna)
      GenServer.stop(tao)
    end
  end

  defp confirm(server, interaction) do
    receive do
      {Managed, _owner, {:presentation, %{"presentation_ref" => reference}}} ->
        IO.puts("1. Anna propone l'invio. L'operatore del demo conferma in GAM.")
        :ok = Server.presented(server, reference)
        approve_pending(server, interaction, reference)
    after
      5_000 -> raise "Anna did not request approval"
    end
  end

  defp approve_pending(server, interaction, reference) do
    receive do
      {Server, ^server, {:pending, ^interaction, _pending}} ->
        {:ok, _decision} = Server.decide(server, nil, reference, :confirm)
    after
      5_000 -> raise "Anna did not enter the approval wait"
    end
  end

  defp reply(server) do
    receive do
      {Server, ^server, {:response, _interaction, message, _metadata}} -> message
    after
      5_000 -> raise "The agent did not return the expected response"
    end
  end
end

PulseExample.Demo.run()
