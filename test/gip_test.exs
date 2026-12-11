defmodule Spectre.Pulse.GIPTest do
  use ExUnit.Case, async: true

  alias Spectre.Pulse.Envelope
  alias Spectre.Pulse.GIP

  @source %{address: "spectre://alpha/gateway", domain: "https://alpha.example"}
  @target %{address: "spectre://beta/gateway", domain: "https://beta.example"}
  @foreign "spectre://gamma/gateway"
  @correlation "018f0f3e-7b20-7fff-b123-abcdef012345"

  test "dispatch requires authenticated sender, target and signed packet scope to agree" do
    bytes = proposal()

    receiver =
      options(@target, @source,
        dispatch: fn packet ->
          send(self(), {:dispatch, packet})
          {:ok, :accepted}
        end
      )

    assert {:ok, reply} = GIP.dispatch(incoming(bytes), context(@source, @target), receiver)
    assert %Envelope{relates_to: @correlation, payload: %{type: "gip.accepted"}} = reply
    assert_received {:dispatch, ^bytes}

    for untrusted <- [
          %{target_identity: @target.address},
          %{target_identity: @target.address, authenticated_identity: @foreign},
          %{target_identity: @foreign, authenticated_identity: @source.address}
        ] do
      assert {:error, :pulse_authentication_mismatch} =
               GIP.dispatch(incoming(bytes), untrusted, receiver)
    end

    assert {:error, :gip_endpoint_mismatch} =
             GIP.dispatch(
               incoming(proposal("https://gamma.example")),
               context(@source, @target),
               receiver
             )

    assert {:error, :pulse_gip_kind_mismatch} =
             GIP.dispatch(%{incoming(bytes) | act: :query}, context(@source, @target), receiver)

    refute_received {:dispatch, _}
  end

  test "a Pulse delivery receipt or uncorrelated reply cannot acknowledge GIP intake" do
    bytes = proposal()
    receipt_only = fn _ -> {:ok, :accepted} end

    assert {:error, :missing_authenticated_pulse_reply} =
             GIP.exchange(bytes, options(@source, @target, round_trip: receipt_only))

    bad_correlation = fn request ->
      reply = replied(request, "gip.accepted", %{"accepted" => true}, relates_to: @correlation)
      {:ok, reply, context(@target, @source)}
    end

    assert {:error, :pulse_correlation_mismatch} =
             GIP.exchange(bytes, options(@source, @target, round_trip: bad_correlation))

    unauthenticated = fn request ->
      reply = replied(request, "gip.accepted", %{"accepted" => true})
      {:ok, reply, %{target_identity: @source.address}}
    end

    assert {:error, :pulse_authentication_mismatch} =
             GIP.exchange(bytes, options(@source, @target, round_trip: unauthenticated))

    correctly_correlated = fn request ->
      {:ok, replied(request, "gip.accepted", %{"accepted" => true}), context(@target, @source)}
    end

    assert {:ok, :accepted} =
             GIP.exchange(bytes, options(@source, @target, round_trip: correctly_correlated))
  end

  test "only an authenticated no-event reply may stop a signed observation pull" do
    bytes = event_request()
    missing = fn _ -> {:error, :unknown_event} end
    receiver = options(@target, @source, dispatch: missing)

    round_trip = fn request ->
      assert request.act == :query
      assert request.payload.type == "gip.event_request"
      assert {:ok, reply} = GIP.dispatch(request, context(@source, @target), receiver)
      {:ok, reply, context(@target, @source)}
    end

    assert {:error, :unknown_event} =
             GIP.exchange(bytes, options(@source, @target, round_trip: round_trip))

    assert {:error, {:pulse_round_trip, :unknown_event}} =
             GIP.exchange(bytes, options(@source, @target, round_trip: missing))

    accepted = fn request ->
      {:ok, replied(request, "gip.accepted", %{"accepted" => true}), context(@target, @source)}
    end

    assert {:error, :unexpected_pulse_gip_reply} =
             GIP.exchange(bytes, options(@source, @target, round_trip: accepted))
  end

  test "signed observation bytes keep the request digest and sequence separate from Pulse correlation" do
    success = outcome(3)
    receiver = options(@target, @source, dispatch: fn _query -> {:ok, success} end)

    round_trip = fn request ->
      assert {:ok, reply} = GIP.dispatch(request, context(@source, @target), receiver)
      assert reply.relates_to == request.id
      {:ok, reply, context(@target, @source)}
    end

    assert {:ok, ^success} =
             GIP.exchange(event_request(), options(@source, @target, round_trip: round_trip))

    wrong_observation = fn request ->
      reply = replied(request, "gip.outcome", %{"packet" => Base.encode64(outcome(2))})
      {:ok, reply, context(@target, @source)}
    end

    assert {:error, :gip_observation_mismatch} =
             GIP.exchange(
               event_request(),
               options(@source, @target, round_trip: wrong_observation)
             )
  end

  test "rejects malformed or oversized data before calling the gateway" do
    dispatch = fn _ -> flunk("invalid packet reached the gateway") end
    receiver = options(@target, @source, dispatch: dispatch, max_packet_bytes: 10)

    assert {:error, :invalid_or_oversized_gip_packet} =
             GIP.dispatch(incoming(proposal()), context(@source, @target), receiver)

    assert {:error, :invalid_or_oversized_gip_packet} =
             GIP.exchange(proposal(), options(@source, @target, max_packet_bytes: 10))

    assert {:error, :invalid_gip_endpoints} =
             GIP.exchange(proposal(), local: @source, peer: @source)

    bogus = %{incoming("a") | payload: %{type: "gip.request", data: %{"packet" => "%"}}}

    assert {:error, :invalid_or_oversized_gip_packet} =
             GIP.dispatch(bogus, context(@source, @target), receiver)
  end

  test "decoded wire envelopes must carry the original message ID" do
    receiver =
      options(@target, @source, dispatch: fn _ -> flunk("request without ID dispatched") end)

    no_id = incoming(proposal()) |> Envelope.to_wire() |> Map.delete("id")

    for request <- [no_id, nil] do
      assert {:error, :pulse_authentication_mismatch} =
               GIP.dispatch(request, context(@source, @target), receiver)
    end

    round_trip = fn request ->
      reply = replied(request, "gip.accepted", %{"accepted" => true})
      {:ok, reply |> Envelope.to_wire() |> Map.delete("id"), context(@target, @source)}
    end

    assert {:error, :pulse_authentication_mismatch} =
             GIP.exchange(proposal(), options(@source, @target, round_trip: round_trip))
  end

  test "a crashing packet inspector or capability classifier is a receiver error" do
    callbacks = [
      inspect_packet: fn _ -> raise ArgumentError, "private decoder diagnostics" end,
      interaction: fn "different.capability@1.0" -> :query end
    ]

    for {phase, failing} <- callbacks do
      receiver =
        options(@target, @source, [
          {phase, failing},
          {:dispatch, fn _ -> flunk("invalid preparation reached the gateway") end}
        ])

      assert {:error, {:gip_callback_failed, ^phase}} =
               GIP.dispatch(incoming(proposal()), context(@source, @target), receiver)
    end
  end

  test "a callback failure can never acknowledge intake or report a missing observation" do
    receiver = options(@target, @source, dispatch: fn _ -> exit(:gateway_unavailable) end)

    assert {:error, {:gip_callback_failed, :dispatch}} =
             GIP.dispatch(incoming(proposal()), context(@source, @target), receiver)

    caller = options(@source, @target, round_trip: fn _ -> throw(:connection_lost) end)

    assert {:error, {:gip_callback_failed, :round_trip}} =
             GIP.exchange(proposal(), caller)
  end

  defp options(local, peer, overrides) do
    [
      local: local,
      peer: peer,
      inspect_packet: &JSON.decode/1,
      interaction: fn "allocation.request@1.0" -> :request end
    ]
    |> Keyword.merge(overrides)
  end

  defp context(from, to),
    do: %{authenticated_identity: from.address, target_identity: to.address, binding: :test}

  defp incoming(bytes) do
    Envelope.new!(
      from: @source.address,
      to: @target.address,
      id: @correlation,
      act: :request,
      payload: %{type: "gip.request", data: %{"packet" => Base.encode64(bytes)}}
    )
  end

  defp replied(request, type, data, opts \\ []) do
    {:ok, reply} = Envelope.reply(request, type, data, opts)
    reply
  end

  defp proposal(from \\ @source.domain) do
    JSON.encode!(%{
      "type" => "request",
      "from" => from,
      "to" => @target.domain,
      "capability" => "allocation.request@1.0"
    })
  end

  defp event_request do
    JSON.encode!(
      Map.merge(observation(3), %{
        "from" => @source.domain,
        "to" => @target.domain,
        "type" => "event_request"
      })
    )
  end

  defp outcome(sequence), do: JSON.encode!(observation(sequence))

  defp observation(sequence) do
    %{
      "from" => @target.domain,
      "to" => @source.domain,
      "type" => "outcome",
      "relates_to" => "allocation-1",
      "sequence" => sequence,
      "request_digest" => "pinned-request-digest"
    }
  end
end
