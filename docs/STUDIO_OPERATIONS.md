# Monitoring AgentServer Activities

Pulse reads Activity identities through `Spectre.Server.activities/2`. The
sampling process must be the Server consumer or a configured submitter.
Remote reads additionally require an authenticated connection that exposes
the Agent and grants `agent.operations.read`. A repeating subscription also
requires `agent.operations.stream`.

## Read one snapshot

```elixir
{:ok, snapshot} =
  Spectre.Pulse.operations(MyApp.Researcher, subject,
    kinds: [:activity],
    include_terminal: false
  )
```

For remote reads pass the trusted adapter's `connection: connection_id`.
Each row contains the Activity reference, logical key, parent, revision and
status. The read path bounds the returned data with `max_binary_bytes`,
`max_depth` and `max_collection_entries`. The `counts` field describes
matching Activities before truncation. Set `include_terminal: true` for
completed, failed and cancelled Activities.

## Enable near-realtime monitoring

Monitoring is enabled by a Studio call, not application configuration. Send on
the authenticated Phoenix WebSocket:

```json
{
  "pulse": "connection",
  "version": 1,
  "type": "agent.operations.monitor.enable",
  "request_id": "operations-panel-42",
  "agent_address": "spectre://acme/researcher",
  "subject": "account-123",
  "interval_ms": 1000,
  "duration_ms": 60000,
  "kinds": ["activity"],
  "include_terminal": false
}
```

Pulse authorizes the request and captures the first snapshot before registering
the subscription. The reply contains sequence `0`:

```json
{
  "pulse": "connection",
  "version": 1,
  "type": "agent.operations.monitor.enabled",
  "monitor": "operations",
  "request_id": "operations-panel-42",
  "subscription_id": "019...",
  "sequence": 0,
  "dropped_updates": 0,
  "snapshot": {
    "capability": "agent.operations.list",
    "counts": {"total": 2, "activity": 2},
    "operations": []
  }
}
```

Periodic frames use `agent.operations.monitor.update` and sequence numbers
starting at `1`. Each update is a complete bounded snapshot, not a delta or a
durable business event. Studio should replace the displayed snapshot for that
subscription and treat sequence gaps as observation gaps.

`dropped_updates` reports samples coalesced while the socket sink was under
backpressure. Sampling never overlaps for one subscription.

An enable failure before the first snapshot uses the safe connection error
frame. A valid caller correlation is preserved as `error.request_id`, together
with `error.monitor: "operations"`; no subscription id is allocated. Studio
should use that correlation to end the pending state and show the returned
kind/code.

## Disable, expiry, and errors

When the panel closes, send:

```json
{
  "pulse": "connection",
  "version": 1,
  "type": "agent.operations.monitor.disable",
  "subscription_id": "019..."
}
```

Pulse replies with `agent.operations.monitor.disabled`. It sends
`agent.operations.monitor.expired` when `duration_ms` elapses and
`agent.operations.monitor.error` when a later sample fails safely.

Subscription ids belong to their monitoring kind and socket session. A runtime
disable call cannot remove an operations subscription, and an unknown id returns
`unknown_operations_monitor_subscription`.

All subscriptions are removed when the owning socket or adapter exits. They are
not resumed after reconnection; Studio must enable them again.

## Adapter-neutral API

A custom transport uses the same authorization and lifecycle:

```elixir
{:ok, session} =
  Spectre.Pulse.Monitoring.start_link(
    connection: trusted_connection_id,
    sink: self()
  )

{:ok, enabled} =
  Spectre.Pulse.Monitoring.enable_operations(session, %{
    "agent_address" => "spectre://acme/researcher",
    "subject" => "account-123",
    "interval_ms" => 1000
  })

receive do
  {:spectre_pulse_monitoring, update} ->
    MyTransport.push(update)
end

{:ok, _disabled} =
  Spectre.Pulse.Monitoring.disable_operations(
    session,
    enabled["subscription_id"]
  )
```

The adapter implements authentication and delivery. Pulse retains Agent
exposure checks, scopes, validation, bounded serialization, timing,
backpressure, expiry, and cleanup.

Trusted host tooling can inspect the active safe catalog:

```elixir
Spectre.Pulse.operation_monitoring_subscriptions()
Spectre.Pulse.operation_monitoring_subscriptions(connection_id)
```
