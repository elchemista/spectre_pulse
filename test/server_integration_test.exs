defmodule Spectre.Pulse.ServerIntegrationTest.Callbacks do
  use Spectre.Server

  def handle_flow({:inbound, :perform}, input, ctx),
    do: respond(ctx, "received:" <> input.meta.pulse.from)

  def handle_flow(route, input, ctx), do: super(route, input, ctx)
end

defmodule Spectre.Pulse.ServerIntegrationTest.Agent do
  use Spectre.Agent, server: Spectre.Pulse.ServerIntegrationTest.Callbacks
  use Spectre.Pulse

  pulsing do
    identity("spectre://subject/receiver")
    state_scope(:peer)
  end

  flow :inbound do
    on(:perform, pulse: "subject.perform")
  end
end

defmodule Spectre.Pulse.ServerIntegrationTest do
  use ExUnit.Case, async: true

  alias Spectre.Pulse
  alias Spectre.Pulse.{Envelope, Error}
  alias Spectre.Pulse.Inbound.Result
  alias Spectre.Server

  alias __MODULE__.Agent

  test "registered subject owners receive independent conversations" do
    subject_a = "pulse-#{System.unique_integer([:positive])}-a"
    subject_b = "pulse-#{System.unique_integer([:positive])}-b"

    {:ok, first} = Spectre.summon(agent: Agent, subject: subject_a, consumer: self())
    {:ok, second} = Spectre.summon(agent: Agent, subject: subject_b, consumer: self())

    on_exit(fn ->
      Spectre.dismiss(Spectre.Server.Supervisor, first)
      Spectre.dismiss(Spectre.Server.Supervisor, second)
    end)

    alpha = envelope("spectre://subject/alpha")
    beta = envelope("spectre://subject/beta")

    assert {:ok, %Result{target: {:agent_server, ^first}, interaction: id_a} = accepted} =
             Pulse.receive(alpha, context(alpha, subject_a))

    assert accepted.input.source.conversation_id == {:pulse_peer, alpha.to, alpha.from}

    assert {:ok, %Result{target: {:agent_server, ^second}, interaction: id_b}} =
             Pulse.receive(beta, context(beta, subject_b))

    assert_receive {Server, ^first, {:response, ^id_a, "received:spectre://subject/alpha", _}},
                   2_000

    assert_receive {Server, ^second, {:response, ^id_b, "received:spectre://subject/beta", _}},
                   2_000
  end

  test "implicit resolution requires a subject and a registered owner" do
    envelope = envelope("spectre://subject/alpha")

    assert {:error, %Error{kind: :routing, reason: :subject_required}} =
             Pulse.receive(envelope, context(envelope, nil))

    assert {:error, %Error{kind: :routing, reason: :server_not_found}} =
             Pulse.receive(envelope, context(envelope, "unregistered"))
  end

  test "a supplied supervisor starts an owner with closed options" do
    envelope = envelope("spectre://subject/alpha")
    subject = "pulse-#{System.unique_integer([:positive])}"
    supervisor = start_supervised!({DynamicSupervisor, strategy: :one_for_one})

    assert {:error, %Error{reason: :invalid_server_options}} =
             Pulse.receive(envelope, context(envelope, subject),
               instance_supervisor: supervisor,
               instance_opts: [unexpected: true]
             )

    assert {:ok, %Result{target: {:agent_server, server}}} =
             Pulse.receive(envelope, context(envelope, subject), instance_supervisor: supervisor)

    assert {:ok, ^server} = Server.Registry.lookup(Agent, subject)
  end

  defp context(envelope, subject) do
    %{authenticated_identity: envelope.from, target: Agent, subject: subject}
  end

  defp envelope(sender) do
    Envelope.new!(
      from: sender,
      to: "spectre://subject/receiver",
      payload: %{type: "subject.perform", data: %{}}
    )
  end
end
