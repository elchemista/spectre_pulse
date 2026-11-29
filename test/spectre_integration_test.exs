defmodule Spectre.Pulse.IntegrationTest.Callbacks do
  use Spectre.Server

  def handle_flow({:remote_work, :perform_research}, input, ctx),
    do: respond(ctx, "accepted:" <> input.meta.pulse.type)

  def handle_flow(route, input, ctx), do: super(route, input, ctx)
end

defmodule Spectre.Pulse.IntegrationTest.Receiver do
  use Spectre.Agent, server: Spectre.Pulse.IntegrationTest.Callbacks
  use Spectre.Pulse

  pulsing do
    identity("spectre://acme/tao")
    state_scope(:agent)
    advertise(capabilities: [:research])
  end

  flow :remote_work do
    on(:perform_research, pulse: "research.perform")
  end
end

defmodule Spectre.Pulse.SpectreIntegrationTest do
  use ExUnit.Case, async: false

  alias Spectre.Pulse.Codec.JSON
  alias Spectre.Pulse.Envelope
  alias Spectre.Pulse.Error
  alias Spectre.Pulse.Inbound.Result, as: InboundResult
  alias Spectre.Pulse.IntegrationTest.Receiver
  alias Spectre.Pulse.Receipt
  alias Spectre.Pulse.Transports.PubSub
  alias Spectre.Pulse.Transports.REST
  alias Spectre.Pulse.Transports.WebSocket

  setup do
    start_supervised!({Spectre.Pulse, id: :integration_pulse_runtime})
    server = start_supervised!({Spectre.Server, agent: Receiver, consumer: self()})
    %{server: server}
  end

  test "inbound envelope runs through AgentServer with deterministic Pulse metadata", %{
    server: server
  } do
    envelope =
      Envelope.new!(
        from: "spectre://acme/anna",
        to: "spectre://acme/tao",
        act: :request,
        payload: %{type: "research.perform", data: %{"topic" => "nautica"}}
      )

    assert {:ok, %InboundResult{} = inbound} =
             Spectre.Pulse.receive(
               envelope,
               %{
                 authenticated_identity: envelope.from,
                 binding: :test,
                 target: Receiver
               },
               agent_server: server
             )

    assert inbound.input.meta.pulse.message_id == envelope.id
    assert inbound.input.meta.pulse.authenticated
    assert inbound.input.meta.pulse.type == "research.perform"
    interaction = inbound.interaction

    assert_receive {Spectre.Server, ^server,
                    {:response, ^interaction, "accepted:research.perform", _}}
  end

  test "declared sender cannot differ from transport-authenticated identity" do
    envelope =
      Envelope.new!(
        from: "spectre://acme/mallory",
        to: "spectre://acme/tao",
        payload: %{type: "research.perform", data: %{}}
      )

    assert {:error, %Error{kind: :authentication, reason: :sender_identity_mismatch}} =
             Spectre.Pulse.receive(envelope, %{
               authenticated_identity: "spectre://acme/anna",
               binding: :test,
               target: Receiver
             })
  end

  test "REST server binding returns 202 technical receipt and uses the same inbound bridge", %{
    server: server
  } do
    envelope =
      Envelope.new!(
        from: "spectre://acme/anna",
        to: "spectre://acme/tao",
        act: :request,
        payload: %{type: "research.perform", data: %{topic: "nautica"}}
      )

    {:ok, body} = JSON.encode(envelope, [])

    response =
      REST.handle_request(body, %{"authorization" => "Bearer test"}, {127, 0, 0, 1},
        agent_server: server,
        authenticator: fn headers, _peer ->
          assert headers["authorization"] == "Bearer test"
          {:ok, "spectre://acme/anna", %{token: :verified}}
        end
      )

    assert response.status == 202
    assert {:ok, receipt} = response.body |> Jason.decode!() |> Receipt.new()
    assert receipt.message_id == envelope.id
    assert receipt.status == :accepted
  end

  test "WebSocket frames resolve their recipient from the local subscriptions", %{server: server} do
    envelope =
      Envelope.new!(
        from: "spectre://acme/anna",
        to: "spectre://acme/tao",
        act: :request,
        payload: %{type: "research.perform", data: %{topic: "nautica"}}
      )

    {:ok, frame} = JSON.encode(envelope, [])

    assert {:ok, %InboundResult{} = inbound} =
             WebSocket.handle_frame(
               frame,
               %{
                 authenticated_identity: envelope.from,
                 peer: self(),
                 verified: %{connection: :authenticated}
               },
               agent_server: server
             )

    assert inbound.target == {:agent_server, server}
    assert inbound.context.binding == :websocket
    assert inbound.context.peer == self()
    assert inbound.input.meta.pulse.peer == nil
    assert inbound.input.meta.pulse.verified.connection == :authenticated
  end

  test "PubSub messages resolve their recipient from the local subscriptions", %{server: server} do
    envelope =
      Envelope.new!(
        from: "spectre://acme/anna",
        to: "spectre://acme/tao",
        payload: %{type: "research.perform", data: %{topic: "nautica"}}
      )

    assert {:ok, %Receipt{message_id: message_id, via: :pub_sub}} =
             PubSub.handle_message(
               {:spectre_pulse, envelope},
               %{
                 authenticated_identity: envelope.from,
                 peer: "research-topic",
                 verified: %{broker: :authenticated}
               },
               agent_server: server
             )

    assert message_id == envelope.id
  end

  test "REST server fails closed without a connection authenticator" do
    envelope =
      Envelope.new!(
        from: "spectre://acme/anna",
        to: "spectre://acme/tao",
        payload: %{type: "research.perform", data: %{}}
      )

    {:ok, body} = JSON.encode(envelope, [])
    response = REST.handle_request(body, %{}, :peer, target: Receiver)

    assert response.status == 401
    assert Jason.decode!(response.body)["error"] == "authentication"
  end
end
