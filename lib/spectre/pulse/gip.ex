defmodule Spectre.Pulse.GIP do
  @moduledoc """
  Carries an exact signed GIP packet in a Pulse envelope.

  The host pins Pulse addresses and GIP domains, supplies its authenticated
  round trip and hands incoming bytes to its GIP gateway. Pulse correlation
  covers this exchange. The GIP gateway still verifies the detached signature
  and governs each proposal or signed observation.
  """

  alias Spectre.Pulse.Address
  alias Spectre.Pulse.Envelope
  alias Spectre.Pulse.InboundContext
  alias Spectre.Pulse.Options
  alias Spectre.Pulse.Payload

  @default_max_packet_bytes 256_000

  @typedoc "A configured mapping between a Pulse address and the peer's GIP domain."
  @type endpoint :: %{address: String.t(), domain: String.t()}

  @typedoc "An intake acknowledgement, exact signed observation bytes, or an exchange error."
  @type result :: {:ok, :accepted | binary()} | {:error, term()}

  @typedoc "An already constructed envelope or its decoded wire fields."
  @type incoming :: Envelope.t() | map()

  @typedoc "Sender and target identities independently verified or resolved by the host."
  @type context :: InboundContext.t() | map() | keyword()

  @typedoc "A reply and its trusted context, or a transport error."
  @type authenticated_reply ::
          {:ok, incoming(), context()} | {:error, term()}

  @typedoc "Options that identify the endpoints and describe their pinned GIP packets."
  @type common_option ::
          {:local, endpoint()}
          | {:peer, endpoint()}
          | {:max_packet_bytes, pos_integer()}
          | {:inspect_packet, (binary() -> {:ok, map()} | {:error, term()})}
          | {:interaction, (String.t() -> :query | :request | nil)}

  @typedoc "Caller options, including the host's authenticated round-trip function."
  @type exchange_option ::
          common_option() | {:round_trip, (Envelope.t() -> authenticated_reply())}

  @typedoc "Receiver options, including the host's signed-packet gateway function."
  @type dispatch_option :: common_option() | {:dispatch, (binary() -> result())}

  @doc """
  Sends an ExGIP transport exchange through the host's authenticated round trip.

  Configure `:local` and `:peer` with pinned endpoint maps. `:inspect_packet`
  decodes bytes into a GIP document and `:interaction` classifies a capability
  reference as `:query` or `:request`. `:round_trip` takes the envelope and
  returns the reply plus context from the authenticating transport. Each call
  creates a new Pulse exchange. A transport-level retry should reuse that envelope.

  Only a correlated reply can acknowledge intake or report an unavailable
  observation. If a host callback raises, throws, or exits, the error names
  the callback phase. Recover the GIP outcome through the original request
  handle when delivery may already have taken place.
  """
  @spec exchange(binary(), [exchange_option()]) :: result()
  def exchange(packet, opts) do
    with {:ok, local, peer} <- endpoints(opts),
         {:ok, limit} <- packet_limit(opts),
         :ok <- check_size(packet, limit),
         {:ok, round_trip} <- callback(opts, :round_trip),
         {:ok, document} <- inspect_packet(packet, local, peer, opts),
         {:ok, type, act} <- request_kind(document, opts),
         {:ok, outgoing} <-
           Envelope.new(
             from: local.address,
             to: peer.address,
             act: act,
             payload: %{type: type, data: encoded_packet(packet)}
           ),
         {:ok, reply} <- invoke(round_trip, :round_trip, outgoing) do
      check_reply(reply, outgoing, document, local, peer, limit, opts)
    end
  end

  @doc """
  Dispatches one authenticated Pulse request to the configured GIP gateway.

  The host supplies `:dispatch`, a one-argument function with the gateway's
  exchange semantics. Context must come from the authenticating transport and
  name the verified sender and local Pulse target. This API returns an envelope
  ready for the host to send over the authenticated return channel. Supply the
  original envelope ID when passing a decoded map. Only packets whose sender,
  recipient and interaction agree with the envelope reach the gateway.
  """
  @spec dispatch(incoming(), context(), [dispatch_option()]) ::
          {:ok, Envelope.t()} | {:error, term()}
  def dispatch(incoming, context, opts) do
    with {:ok, local, peer} <- endpoints(opts),
         {:ok, limit} <- packet_limit(opts),
         {:ok, packet_dispatch} <- callback(opts, :dispatch),
         {:ok, incoming} <- authenticated(incoming, context, peer, local),
         :ok <- matches_exchange(incoming, nil),
         {:ok, packet} <- decode_packet(incoming.payload, limit),
         {:ok, document} <- inspect_packet(packet, peer, local, opts),
         {:ok, type, act} <- request_kind(document, opts),
         :ok <- matches_kind(incoming, type, act),
         {:ok, result} <- invoke(packet_dispatch, :dispatch, packet) do
      build_reply(result, incoming, document, local, peer, limit, opts)
    end
  end

  defp endpoints(opts) do
    with {:ok, opts} <- Options.keyword(opts),
         {:ok, local} <- endpoint(opts[:local]),
         {:ok, peer} <- endpoint(opts[:peer]),
         true <- local.address != peer.address and local.domain != peer.domain do
      {:ok, local, peer}
    else
      _ -> {:error, :invalid_gip_endpoints}
    end
  end

  defp endpoint(%{address: address, domain: domain}) when is_binary(domain) and domain != "" do
    with {:ok, canonical} <- Address.normalize(address),
         do: {:ok, %{address: canonical, domain: domain}}
  end

  defp endpoint(_), do: {:error, :invalid_gip_endpoint}

  defp packet_limit(opts),
    do: Options.positive_integer(opts, :max_packet_bytes, @default_max_packet_bytes)

  defp callback(opts, key) do
    case opts[key] do
      fun when is_function(fun, 1) -> {:ok, fun}
      _ -> {:error, {:invalid_gip_callback, key}}
    end
  end

  defp invoke(callback, phase, argument) do
    {:ok, callback.(argument)}
  catch
    _, _ -> {:error, {:gip_callback_failed, phase}}
  end

  defp inspect_packet(packet, from, to, opts) do
    with {:ok, inspect_packet} <- callback(opts, :inspect_packet),
         {:ok, result} <- invoke(inspect_packet, :inspect_packet, packet) do
      case result do
        {:ok, %{"from" => sender, "to" => recipient} = packet_document}
        when sender == from.domain and recipient == to.domain ->
          {:ok, packet_document}

        {:ok, %{}} ->
          {:error, :gip_endpoint_mismatch}

        {:error, _} = error ->
          error

        _ ->
          {:error, :invalid_gip_packet}
      end
    end
  end

  defp request_kind(%{"type" => "event_request"}, _opts),
    do: {:ok, "gip.event_request", :query}

  defp request_kind(%{"type" => "request", "capability" => capability}, opts)
       when is_binary(capability) do
    with {:ok, interaction} <- callback(opts, :interaction),
         {:ok, result} <- invoke(interaction, :interaction, capability) do
      case result do
        act when act in [:request, :query] -> {:ok, "gip.request", act}
        _ -> {:error, :unknown_gip_interaction}
      end
    end
  end

  defp request_kind(_, _), do: {:error, :unsupported_gip_packet}

  defp authenticated(envelope, context, from, to) do
    with true <- is_map(envelope) and (is_map_key(envelope, :id) or is_map_key(envelope, "id")),
         {:ok, envelope} <- Envelope.new(envelope),
         {:ok, identity} <- InboundContext.normalize(context),
         true <- identity.authenticated_identity == from.address and envelope.from == from.address,
         true <- identity.target_identity == to.address and envelope.to == to.address do
      {:ok, envelope}
    else
      _ -> {:error, :pulse_authentication_mismatch}
    end
  end

  defp matches_exchange(%Envelope{relates_to: id}, id), do: :ok
  defp matches_exchange(_, _), do: {:error, :pulse_correlation_mismatch}

  defp matches_kind(%Envelope{payload: %Payload{type: type}, act: act}, type, act), do: :ok
  defp matches_kind(_, _, _), do: {:error, :pulse_gip_kind_mismatch}

  defp check_size(packet, limit)
       when is_binary(packet) and byte_size(packet) > 0 and byte_size(packet) <= limit,
       do: :ok

  defp check_size(_, _), do: {:error, :invalid_or_oversized_gip_packet}

  defp encoded_packet(packet), do: %{"packet" => Base.encode64(packet)}

  defp decode_packet(%Payload{data: %{"packet" => encoded} = data}, limit)
       when map_size(data) == 1 and is_binary(encoded) and
              byte_size(encoded) <= 4 * div(limit + 2, 3) do
    with {:ok, packet} <- Base.decode64(encoded),
         :ok <- check_size(packet, limit) do
      {:ok, packet}
    else
      _ -> {:error, :invalid_or_oversized_gip_packet}
    end
  end

  defp decode_packet(_, _), do: {:error, :invalid_or_oversized_gip_packet}

  defp build_reply(
         {:ok, :accepted},
         request,
         %{"type" => "request"},
         _local,
         _peer,
         _limit,
         _opts
       ),
       do: Envelope.reply(request, "gip.accepted", %{"accepted" => true})

  defp build_reply(
         {:error, :unknown_event},
         request,
         %{"type" => "event_request"},
         _local,
         _peer,
         _limit,
         _opts
       ),
       do: Envelope.reply(request, "gip.unavailable", %{"reason" => "unknown_event"})

  defp build_reply(
         {:ok, packet},
         request,
         %{"type" => "event_request"} = query,
         local,
         peer,
         limit,
         opts
       ) do
    with :ok <- check_size(packet, limit),
         {:ok, document} <- inspect_packet(packet, local, peer, opts),
         :ok <- matches_observation(document, query) do
      Envelope.reply(request, "gip.outcome", encoded_packet(packet))
    end
  end

  defp build_reply({:error, _} = error, _request, _document, _local, _peer, _limit, _opts),
    do: error

  defp build_reply(_, _request, _document, _local, _peer, _limit, _opts),
    do: {:error, :unexpected_gip_dispatch_response}

  defp check_reply({:ok, response, context}, request, document, local, peer, limit, opts) do
    with {:ok, response} <- authenticated(response, context, peer, local),
         :ok <- matches_exchange(response, request.id) do
      read_reply(response, document, peer, local, limit, opts)
    end
  end

  defp check_reply({:error, reason}, _request, _document, _local, _peer, _limit, _opts),
    do: {:error, {:pulse_round_trip, reason}}

  defp check_reply(_, _request, _document, _local, _peer, _limit, _opts),
    do: {:error, :missing_authenticated_pulse_reply}

  defp read_reply(
         %Envelope{
           act: :inform,
           payload: %Payload{type: "gip.accepted", data: %{"accepted" => true} = data}
         },
         %{"type" => "request"},
         _peer,
         _local,
         _limit,
         _opts
       )
       when map_size(data) == 1,
       do: {:ok, :accepted}

  defp read_reply(
         %Envelope{
           act: :inform,
           payload: %Payload{type: "gip.unavailable", data: %{"reason" => "unknown_event"} = data}
         },
         %{"type" => "event_request"},
         _peer,
         _local,
         _limit,
         _opts
       )
       when map_size(data) == 1,
       do: {:error, :unknown_event}

  defp read_reply(
         %Envelope{act: :inform, payload: %Payload{type: "gip.outcome"} = payload},
         %{"type" => "event_request"} = query,
         peer,
         local,
         limit,
         opts
       ) do
    with {:ok, packet} <- decode_packet(payload, limit),
         {:ok, document} <- inspect_packet(packet, peer, local, opts),
         :ok <- matches_observation(document, query) do
      {:ok, packet}
    end
  end

  defp read_reply(_, _query, _peer, _local, _limit, _opts),
    do: {:error, :unexpected_pulse_gip_reply}

  defp matches_observation(
         %{
           "type" => "outcome",
           "relates_to" => id,
           "sequence" => sequence,
           "request_digest" => digest
         },
         %{"relates_to" => id, "sequence" => sequence, "request_digest" => digest}
       ),
       do: :ok

  defp matches_observation(_, _), do: {:error, :gip_observation_mismatch}
end
