defmodule Spectre.Pulse.ServerTool do
  @moduledoc """
  AgentServer tool adapter for protocol discovery and governed agent messages.
  Sending is exposed only through an explicit host operation binding.
  """
  alias Spectre.GAM.Value
  alias Spectre.Pulse.{Config, Envelope, Error, Receipt}

  @behaviour Spectre.Server.GAM.EffectAdapter

  @typedoc "The portable representation of transport acceptance returned to the host."
  @type receipt :: %{
          message_id: String.t(),
          status: :accepted,
          via: atom() | String.t() | nil,
          route_id: term(),
          accepted_at: String.t()
        }

  @typedoc "A bounded error that reports whether a send may have occurred."
  @type delivery_error :: %{
          kind: atom(),
          outcome: :not_sent | :outcome_unknown,
          message: String.t()
        }

  @doc "Declares the execution adapter for explicitly bound sending."
  @spec effects(map()) :: map()
  def effects(config) do
    Map.new(bindings!(config), fn {:send, operation} ->
      {operation,
       %{
         contract: 1,
         adapter: __MODULE__,
         operation: :send,
         side_effect: :non_idempotent,
         material: :arguments,
         partition: [],
         schema_hash: nil,
         config: %{}
       }}
    end)
  end

  @doc "Executes an admitted message without retry, preserving transport uncertainty."
  @spec execute_effect(atom() | String.t(), map(), map()) ::
          {:ok, receipt()}
          | {:error, :definitive_no_effect | :ambiguous, delivery_error() | :invalid_pulse_effect}
  @impl Spectre.Server.GAM.EffectAdapter
  def execute_effect(:send, args, context) do
    case execute(args, context) do
      {:ok, receipt} -> {:ok, receipt}
      {:error, %{outcome: :not_sent} = reason} -> {:error, :definitive_no_effect, reason}
      {:error, reason} -> {:error, :ambiguous, reason}
    end
  end

  def execute_effect(_, _, _), do: {:error, :definitive_no_effect, :invalid_pulse_effect}

  @doc "Declares the protocol and contacts tools, with sending enabled by a host operation binding."
  @spec tools(map()) :: %{pulse: map()}
  def tools(config) do
    bindings = bindings!(config)

    operations =
      Map.new(
        [:protocol, :contacts],
        &{&1, %{path: :cognitive, retry: :safe, max_bytes: 1_048_576}}
      )

    operations =
      case Keyword.get(bindings, :send) do
        nil ->
          operations

        operation ->
          Map.put(operations, :send, %{
            path: :governed,
            operation: operation,
            max_bytes: 1_048_576
          })
      end

    %{pulse: %{contract: 1, adapter: __MODULE__, default: nil, operations: operations}}
  end

  @doc "Verifies tool arguments and freezes a sender and message ID for a governed send."
  @spec prepare(atom(), list(), map()) :: {:ok, map()} | {:error, atom() | delivery_error()}
  def prepare(operation, [], _trusted) when operation in [:protocol, :contacts], do: {:ok, %{}}

  def prepare(:send, [attrs], %{agent: agent})
      when is_map(attrs) and is_atom(agent) and not is_nil(agent) do
    with true <- Map.keys(attrs) -- [:to, :act, :payload, :relates_to, :metadata] == [],
         {:ok, config} <- Config.fetch(agent),
         {:ok, envelope} <- Envelope.new(Map.put(attrs, :from, config.identity)) do
      args = envelope |> Envelope.to_wire() |> Map.delete("id")
      {:ok, Map.put(args, "pulse_message_id", envelope.id)}
    else
      false ->
        {:error, :unsupported_pulse_fields}

      {:error, %Error{} = error} ->
        {:error, portable_error(error)}
    end
  end

  def prepare(_, _, _), do: {:error, :invalid_pulse_tool_request}

  @doc "Reads the transport protocol or the current agent's public contact information."
  @spec invoke(atom(), map(), map()) ::
          {:ok, map() | [map()]} | {:error, :invalid_pulse_tool_request}
  def invoke(:protocol, _args, _context), do: {:ok, Spectre.Pulse.protocol()}

  def invoke(:contacts, _args, %{service_context: %{agent: agent}})
      when is_atom(agent) and not is_nil(agent) do
    {:ok,
     Enum.map(Spectre.Pulse.contacts(agent), fn contact ->
       %{
         key: contact.key,
         identity: contact.identity,
         display_name: contact.display_name,
         capabilities: contact.capabilities
       }
     end)}
  end

  def invoke(_, _, _), do: {:error, :invalid_pulse_tool_request}

  @doc "Converts a tool result into a portable reply for Spectre's callback."
  @spec project(atom(), term()) ::
          {:ok, {:ok, term()} | {:error, delivery_error()}} | {:error, :invalid_pulse_tool_result}
  def project(_operation, {:ok, value}), do: {:ok, {:ok, value}}

  def project(_operation, {:error, reason}), do: {:ok, {:error, portable_error(reason)}}
  def project(_operation, _result), do: {:error, :invalid_pulse_tool_result}

  @doc """
  Delivers arguments approved by the host using its trusted command context.

  For a Spectre GAM act, the prepared arguments carry the UUIDv7 frozen at
  approval. Native hosts can pass an explicit UUIDv7 as the command ID.
  A successful result acknowledges transport acceptance.
  """
  @spec execute(map(), map()) :: {:ok, receipt()} | {:error, delivery_error()}
  def execute(attrs, %{agent: agent, command_id: command_id})
      when is_map(attrs) and is_atom(agent) and not is_nil(agent) and is_binary(command_id) do
    with {:ok, config} <- Config.fetch(agent),
         {:ok, envelope} <- admitted_envelope(attrs, command_id, config),
         {:ok, %Receipt{} = receipt} <-
           Spectre.Pulse.deliver(envelope, network: config.network, directory: config.directory) do
      project_receipt(receipt)
    else
      {:error, reason} -> {:error, portable_error(reason)}
    end
  rescue
    _ -> {:error, portable_error(:pulse_delivery_exception)}
  catch
    _, _ -> {:error, portable_error(:pulse_delivery_failure)}
  end

  def execute(attrs, _context) when is_map(attrs),
    do: {:error, portable_error(Error.not_sent(:validation, :command_id_required))}

  def execute(_attrs, _context),
    do: {:error, portable_error(Error.not_sent(:validation, :invalid_pulse_tool_request))}

  defp admitted_envelope(attrs, command_id, config) do
    message_id = message_id(command_id, attrs)

    attrs
    |> Map.drop([:id, :from, "id", "from", "pulse_message_id"])
    |> Map.merge(%{"id" => message_id, "from" => config.identity})
    |> Envelope.new()
  end

  # GAM freezes the prepared payload and supplies its act reference as the command ID.
  defp message_id("act:" <> <<digest::binary-size(64)>> = reference, attrs) do
    if Regex.match?(~r/\A[0-9a-f]{64}\z/, digest),
      do: Map.get(attrs, "pulse_message_id"),
      else: reference
  end

  defp message_id(command_id, _attrs), do: command_id

  defp project_receipt(receipt) do
    result = %{
      message_id: receipt.message_id,
      status: receipt.status,
      via: receipt.via,
      route_id: receipt.route_id,
      accepted_at: DateTime.to_iso8601(receipt.accepted_at)
    }

    case Value.validate(result, max_bytes: 4096) do
      :ok -> {:ok, result}
      {:error, _} -> {:error, portable_error(:invalid_pulse_receipt)}
    end
  end

  defp portable_error(%Error{} = error) do
    %{
      kind: if(is_atom(error.kind), do: error.kind, else: :transport),
      outcome: if(error.outcome == :not_sent, do: :not_sent, else: :outcome_unknown),
      message: bounded_reason(error.reason)
    }
  end

  defp portable_error(reason),
    do: %{kind: :transport, outcome: :outcome_unknown, message: bounded_reason(reason)}

  defp bounded_reason(reason) do
    case Value.validate(reason, max_bytes: 2048) do
      :ok -> inspect(reason, limit: 20, printable_limit: 256)
      {:error, _} -> "pulse error details unavailable"
    end
  end

  defp bindings!(config) do
    bindings = Keyword.get(Map.get(config, :options, []), :bind, [])

    unless Keyword.keyword?(bindings) and
             length(Keyword.keys(bindings)) == length(Enum.uniq(Keyword.keys(bindings))) and
             Enum.all?(bindings, fn {key, operation} ->
               key == :send and is_atom(operation) and operation not in [nil, true, false]
             end) do
      raise ArgumentError, "pulse bind: expects unique send: host_operation entries"
    end

    bindings
  end
end
