# Getting started with Spectre Pulse

Pulse delivers messages between agents. In this example, Anna asks Tao to
research a topic. Anna's server asks for approval before sending. Tao's server
receives the message and runs the matching flow.

## Run the local example

From the Pulse checkout, run these commands.

```sh
mix deps.get
mix run examples/local_agents.exs
```

The example starts two Spectre Servers on the same BEAM node. It prints the
approval, the delivery acknowledgement and Tao's reply. The script confirms the
operation as the demo operator. In an application, display the proposal and use
the authenticated operator's decision.

[Runnable example](../examples/local_agents.exs)

## Follow the message

1. **Identify the agents.** Anna uses `spectre://example/anna` and Tao uses
   `spectre://example/tao`. These are logical addresses. In the demo the
   address resolves to a mailbox on the same node.
2. **Choose a message type.** Anna sends a `research.perform` request with the
   topic in the payload. Tao has a flow that matches this type.
3. **Allow the operation.** The Stack binds the send helper to the
   `:send_research` GAM operation. Anna's server asks for confirmation because
   the host configures that operation with `confirm: true`.
4. **Deliver and react.** Pulse resolves Tao's local subscription. Tao's
   Spectre Server receives an input and produces its own reply. That reply
   is separate from the acknowledgement that Pulse delivered the message.

## Read the two short declarations

The Stack gives Anna's server a governed `:send` helper.

```elixir
defmodule MyApp.Stack do
  use Spectre.Stack
  install(Spectre.Pulse, bind: [send: :send_research])
end
```

Anna's server uses `use Spectre.Server, tools: MyApp.Stack` and calls the helper
inside its flow. The recipient address and message type go in the request.

```elixir
pulse(ctx,
  {:send,
   %{
     to: "spectre://example/tao",
     act: :request,
     payload: %{type: "research.perform", data: "nautical market"}
   }},
  on_result: :sent
)
```

Tao's agent matches the message type with `on(:research, pulse: "research.perform")`.
Its server implements `handle_flow/3` and reads the topic from `input.text`.
The host starts Tao's server and binds the live process to the local address.

```elixir
{:ok, tao} = Spectre.Server.start_link(agent: MyApp.Tao, consumer: self())
{:ok, _endpoint} = Spectre.Pulse.Local.subscribe(MyApp.Tao, inbound: [agent_server: tao])
```

The Agent's `pulsing` block configures its address and can also declare
contacts or a discovery directory. To expose agents across different nodes,
configure the corresponding connection in the host. A `spectre://` address
identifies the intended agent. The connection supplies authentication.

[AgentServer integration](SPECTRE_0_4.md) · [Connections and transports](CONNECTIONS_AND_TRANSPORTS.md)

## Try messages that carry a GIP request

Use Pulse to carry a signed GIP request when a service needs to govern its own
capability execution and publish a verifiable outcome. The second demo shows
how to recover that outcome after a lost response.

[GIP over Pulse guide](GIP.md) · [Delivery and security](DELIVERY_AND_SECURITY.md)
