# Pulse with Spectre AgentServer

[README](../README.md) · [Migration](MIGRATING_TO_0_4.md) · [Public API](PUBLIC_API.md)

## Helper contract

| Input | Path | Callback result |
| --- | --- | --- |
| `{:protocol}` | Cognitive | `{:ok, protocol_map}` |
| `{:contacts}` | Cognitive | `{:ok, [%{key: ..., identity: ..., display_name: ..., capabilities: ...}]}` |
| `{:send, attrs}` | Governed when bound | GAM result rather than a raw synchronous receipt |

There is no default operation; descriptor budgets are 1 MiB. Contacts omit live
route handles and private metadata. Sending accepts only `:to`, `:act`, `:payload`,
`:relates_to` and `:metadata`. Sender identity and command id are trusted inputs,
not model options. Bindings reject unknown keys, duplicates, nil and non-atoms.

```elixir
install Spectre.Pulse, bind: [send: :notify_agent]
```

The Agent's Pulse configuration supplies identity, contacts, discovery directory
and network. The retained `pulsing` declarations can configure those values:

```elixir
defmodule MyApp.SupportAgent do
  use Spectre.Agent, stack: MyApp.AI, server: MyApp.SupportServer
  use Spectre.Pulse

  pulsing do
    identity "spectre://support/assistant"
    network MyApp.DeliveryNetwork
  end
  # Keep the Agent's flow declarations here as well.
end
```

`use Spectre.Pulse` imports the optional Agent configuration DSL; it is not an
import of the Server's generated helper. `MyApp.DeliveryNetwork` is a host
implementation of `Spectre.Pulse.Network`, not a built-in provider. The Stack
selects available transport/directory modules; Pulse's existing application
transport infrastructure remains host-supervised, not implicitly per-Server.

## The governed send boundary

Before starting a Server that selects the bound Stack, configure its allowed
operation and confirmation policy:

```elixir
{:ok, server} = Spectre.Server.start_link(
  agent: MyApp.SupportAgent,
  identity: %{subject: authenticated_user.id},
  consumer: self(),
  gam: [operations: %{notify_agent: [confirm: true]}])
```

AgentServer creates its GAM boundary and frozen presentation automatically.
During preparation, the Pulse adapter creates a UUIDv7 for the envelope and
stores it with the arguments that GAM freezes for approval. After admission,
Spectre supplies its own act reference as the command ID. Pulse uses the
prepared message ID on the wire, so each execution of that admitted act refers
to the same message. A host calling the native executor can supply a trusted
UUIDv7 command ID directly. Pulse derives the sender from the configured agent
and validates the envelope before dispatch.

A successful native execution result contains only `message_id`, `status`, `via`,
`route_id` and ISO `accepted_at`. Error maps retain `outcome: :not_sent` or
`:outcome_unknown` and bounded portable details. Generic/nonportable failures are
conservatively unknown. Map unknown delivery to a GAM `:ambiguous` outcome rather
than definitive failure. A stable message id supports correlation, but Pulse's
protocol does not guarantee exactly-once delivery.

In `handle_result/3`, a successful admitted send is represented by
`{:governed, %{outcome: %{status: :succeeded}}}`; ambiguous effects retain
`:ambiguous`. Technical acceptance is not a remote business-task result. A remote
answer is a separate envelope correlated using `relates_to`.

## Authenticated ingress into the existing Server

```elixir
trusted_context = %{
  target: MyApp.SupportAgent,
  authenticated_identity: authenticated_peer.address,
  binding: :https
}
{:ok, accepted} = Spectre.Pulse.receive(envelope, trusted_context, agent_server: server)
interaction = accepted.interaction
# The Server consumer receives responses for this interaction.
```

`authenticated_peer` comes from the transport's verified authentication boundary;
it is not inferred from `envelope.from`. Normal sender/recipient checks, payload
validation, authorization, mapping and conversation scope run before enqueueing.
The host resolves the correct Server and consumes its eventual responses. The
receipt means input acceptance, not completion of the Agent's work.

A host can pass the trusted `subject:` from its authenticated connection when
it uses Spectre's registry. Pulse asks Spectre for the AgentServer that owns that
subject. If the host supplies an `instance_supervisor:`, Pulse can ask Spectre
to summon the AgentServer. The subject comes from the host's authorization
context. See [Phoenix](PHOENIX.md) and [delivery and security](DELIVERY_AND_SECURITY.md).

To route on the validated Pulse payload type, declare
`on :work, pulse: "support.work"` in the Agent and implement its
`handle_flow/3` callback in the Server.

## Mounted Activities

Use `pulse` in a mounted Activity's AgentServer callbacks with the same installed
Stack. The mount keeps its own state and checkpoint while sharing the root GAM
Domain. A bound send requires the root operation and the mount's matching
`governed:` permission. Reconcile an uncertain transport outcome before
retrying. [Core Activity guide](https://github.com/elchemista/spectre/blob/refs/tags/0.5.0/docs/ACTIVITY_MOUNTS.md).

## Command lifecycle

Return the context containing the helper command and receive its tagged result
in `handle_result/3`. Invalid input is reported as
`{:error, {:tool_rejected, tool, operation, reason}}`. Recovery and acquired results
remain scoped to the original command; native package calls outside the Server
retain their own host boundary. See the
[Server lifecycle](https://github.com/elchemista/spectre/blob/refs/tags/0.5.0/docs/STACK_TOOLS.md) and
[Managed GAM guide](https://github.com/elchemista/spectre/blob/refs/tags/0.5.0/docs/MANAGED_GAM.md).
