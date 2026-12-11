# Carry signed GIP packets over Pulse

`Spectre.Pulse.GIP` lets a host carry signed GIP packets through authenticated Pulse channels. The host chooses how to exchange Pulse envelopes and how to authenticate the sending and receiving addresses. The GIP gateways verify packets, apply local governance and record outcomes. [GIP Pulse profile](https://github.com/elchemista/gip/tree/main/profiles/pulse)

Pin both endpoint mappings in host configuration. Set an ExGIP client's transport to `{Spectre.Pulse.GIP, options}` and provide a round-trip callback that returns the reply envelope and its trusted inbound context. Resolve capability interaction kinds against the locally pinned manifest.

```elixir
inspect_packet = fn bytes ->
  with {:ok, %{body: body}} <- ExGIP.Wire.unpack(bytes),
       do: ExGIP.Wire.decode(body)
end

sender = %{address: "spectre://alpha/gateway", domain: "https://alpha.example"}
receiver = %{address: "spectre://beta/gateway", domain: "https://beta.example"}

options = [
  local: sender,
  peer: receiver,
  inspect_packet: inspect_packet,
  interaction: &MyApp.Contracts.interaction/1,
  round_trip: &MyApp.Pulse.round_trip/1
]

client = ExGIP.Client.new(caller_gateway, {Spectre.Pulse.GIP, options})
```

`MyApp.Contracts.interaction/1` takes a versioned capability reference and returns `:query`, `:request` or `nil` for an unknown capability. `MyApp.Pulse.round_trip/1` takes one envelope and returns `{:ok, reply, authenticated_context}` or `{:error, reason}`. The context includes the authenticated reply sender and the trusted local target as `authenticated_identity` and `target_identity`. Derive both from the transport and local routing. Pulse delivery receipts report technical delivery. A round trip waits for an application reply. The bridge defaults to a 256,000-byte limit for packed GIP packets. Set `:max_packet_bytes` within the host's envelope limit, allowing for Base64 expansion.

The receiver calls `Spectre.Pulse.GIP.dispatch/3` after authenticating the inbound channel and resolving its target. It can reuse the packet inspector and the interaction classification. Set `local: receiver`, `peer: sender` and `dispatch: &ExGIP.dispatch(receiver_gateway, &1)`. It returns an envelope to send over the authenticated return channel. ExGIP checks the signed endpoint identities and applies its current authority. The `inspect_packet` callback only reads the fields needed to correlate the exchange.

Preserve the original Pulse envelope ID when decoding or forwarding a message.
If a host callback raises, throws, or exits, the bridge returns
`{:error, {:gip_callback_failed, phase}}` with the callback name. An error in
`:dispatch` or `:round_trip` can follow a completed delivery. Keep the GIP
request handle and use it to recover the outcome.

## Envelope mapping

| Payload type | Pulse act | Payload data |
| --- | --- | --- |
| `gip.request` | `request` or `query` | `{ "packet": "…" }` |
| `gip.event_request` | `query` | `{ "packet": "…" }` |
| `gip.accepted` | `inform` | `{ "accepted": true }` |
| `gip.outcome` | `inform` | `{ "packet": "…" }` |
| `gip.unavailable` | `inform` | `{ "reason": "unknown_event" }` |

`packet` is Base64 of the original packed GIP bytes. Every reply refers to the current Pulse envelope ID in `relates_to`. A signed observation also names the original GIP request and its digest, and matches the sequence in the signed retrieval. `gip.accepted` acknowledges intake. `gip.unavailable` says the requested event is currently absent. ExGIP advances the caller projection only after verifying a signed outcome. After a response interruption, recover through ExGIP using the original request handle. A retransmission within one Pulse round trip keeps the same Pulse envelope ID.

The example project verifies the mapping through Pulse JSON encoding, actual ExGIP gateways and signed observations. It uses a host callback to model an authenticated channel.

```sh
cd examples/gip
SPECTRE_PULSE_EX_GIP_PATH=/path/to/ex_gip mix deps.get
SPECTRE_PULSE_EX_GIP_PATH=/path/to/ex_gip mix run demo.exs
SPECTRE_PULSE_EX_GIP_PATH=/path/to/ex_gip mix test --warnings-as-errors
```

The demo deliberately loses the first delivery reply. The caller follows
the original GIP request ID and verifies receipt and completion. A retry
reads the same result at sequence 3. [Guida pratica in italiano](../examples/gip/README.md)
