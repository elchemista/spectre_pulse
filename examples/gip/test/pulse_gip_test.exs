defmodule PulseGIPExample.IntegrationTest do
  use ExUnit.Case, async: true

  alias ExGIP.{Client, Example, Wire}
  alias Spectre.Pulse.Codec.JSON, as: PulseJSON
  alias Spectre.Pulse.{Envelope, GIP}

  @alpha %{address: "spectre://alpha/gateway", domain: "https://alpha.example"}
  @beta %{address: "spectre://beta/gateway", domain: "https://beta.example"}
  @fixture "alpha-beta"

  @moduletag tmp_dir: System.pid()

  setup %{tmp_dir: directory} do
    keys = Example.keys()

    alpha = gateway(@alpha, keys, directory)
    beta = gateway(@beta, keys, directory)
    :ok = ExGIP.put_relation(beta, Example.doc(@fixture, "relation"))

    receiver = [local: @beta, peer: @alpha, dispatch: &ExGIP.dispatch(beta, &1)] ++ callbacks()

    carrier =
      [local: @alpha, peer: @beta, round_trip: &round_trip(&1, receiver)] ++ callbacks()

    %{alpha: alpha, beta: beta, client: Client.new(alpha, {GIP, carrier}), carrier: carrier}
  end

  test "preserves the original signed bytes and verifies the entire observation chain", c do
    raw = Example.raw(@fixture, "request")
    :ok = ExGIP.put_review(c.beta, raw, Example.facts(@fixture))

    assert {:ok, signed} = ExGIP.send_request(c.alpha, raw)
    assert {:ok, handle} = Client.submit(c.client, raw)

    assert_received {:pulse_request, %Envelope{act: :request, payload: proposal}}
    assert proposal.type == "gip.request"
    assert {:ok, packed} = Base.decode64(proposal.data["packet"])
    assert packed == Wire.pack(signed)
    assert {:ok, %{body: ^raw}} = Wire.unpack(packed)

    assert {:ok, %{"status" => "received", "sequence" => 1}} = Client.sync(c.client, handle)

    assert_received {:pulse_request,
                     %Envelope{act: :query, payload: %{type: "gip.event_request"}}}

    assert {:ok, %{"status" => "admitted"}} = ExGIP.advance(c.beta, @alpha.domain, handle.id)
    assert {:ok, %{"status" => "completed"}} = ExGIP.advance(c.beta, @alpha.domain, handle.id)
    assert {:ok, %{"status" => "completed", "sequence" => 3}} = Client.sync(c.client, handle)
    assert {:ok, %{"status" => "completed", "sequence" => 3}} = Client.status(c.client, handle)
  end

  test "classifies a query through a pinned capability and retrieves the signed receipt", c do
    raw =
      @fixture
      |> Example.doc("request")
      |> Map.merge(%{
        "id" => "query-1",
        "capability" => "capacity.search@1.0",
        "input" => %{"pool_ref" => "public-capacity"},
        "evidence_refs" => []
      })
      |> JSON.encode!()

    assert {:ok, handle} = Client.submit(c.client, raw)
    assert_received {:pulse_request, %Envelope{act: :query, payload: %{type: "gip.request"}}}
    assert {:ok, %{"status" => "received", "sequence" => 1}} = Client.sync(c.client, handle)
  end

  test "an authenticated Pulse wrapper cannot substitute for a valid GIP signature", c do
    raw = Example.raw(@fixture, "request")
    assert {:ok, packet} = ExGIP.send_request(c.alpha, raw)
    forged = Wire.pack(%{packet | signature: <<0::512>>})

    assert {:error, {:pulse_round_trip, _}} = GIP.exchange(forged, c.carrier)

    assert {:error, :unknown_request} =
             ExGIP.status(c.beta, :inbound, @alpha.domain, JSON.decode!(raw)["id"])
  end

  test "an interrupted response is reconciled with the same GIP request handle", c do
    send_and_lose_reply = fn envelope ->
      case c.carrier[:round_trip].(envelope) do
        {:ok, _, _} -> {:error, :disconnected}
        error -> error
      end
    end

    broken = Client.new(c.alpha, {GIP, Keyword.put(c.carrier, :round_trip, send_and_lose_reply)})
    request = Example.raw(@fixture, "request")

    assert {:error, {:delivery_failed, handle, {:pulse_round_trip, :disconnected}}} =
             Client.submit(broken, request)

    assert {:ok, %{"status" => "received"}} = Client.sync(c.client, handle)
    assert {:ok, ^handle} = Client.retry(c.client, handle)
    assert {:ok, %{"status" => "received", "sequence" => 1}} = Client.sync(c.client, handle)
  end

  defp gateway(endpoint, keys, directory) do
    opts = Example.options(endpoint.domain, keys, directory, store: :ets)
    start_supervised!(Supervisor.child_spec({ExGIP, opts}, id: endpoint.domain))
  end

  defp callbacks do
    [
      inspect_packet: fn packet ->
        with {:ok, %{body: body}} <- Wire.unpack(packet), do: Wire.decode(body)
      end,
      interaction: fn
        "capacity.search@1.0" -> :query
        "allocation.request@1.0" -> :request
        _ -> nil
      end
    ]
  end

  defp round_trip(outgoing, receiver) do
    send(self(), {:pulse_request, outgoing})

    with {:ok, incoming} <- json_transport(outgoing),
         {:ok, reply} <- GIP.dispatch(incoming, context(@alpha, @beta), receiver),
         {:ok, decoded} <- json_transport(reply) do
      {:ok, decoded, context(@beta, @alpha)}
    end
  end

  defp json_transport(envelope) do
    with {:ok, json} <- PulseJSON.encode(envelope, []), do: PulseJSON.decode(json, [])
  end

  defp context(from, to),
    do: %{authenticated_identity: from.address, target_identity: to.address, binding: :test}
end
