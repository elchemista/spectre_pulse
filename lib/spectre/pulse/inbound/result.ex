defmodule Spectre.Pulse.Inbound.Result do
  @moduledoc """
  The local result of accepting an inbound Pulse envelope.

  AgentServer acceptance sets `interaction`. The Server consumer receives responses
  separately.
  """

  defstruct [
    :envelope,
    :context,
    :canonical_sender,
    :target,
    :input,
    :interaction,
    :receipt
  ]

  @type t :: %__MODULE__{
          envelope: Spectre.Pulse.Envelope.t(),
          context: Spectre.Pulse.InboundContext.t(),
          canonical_sender: String.t(),
          target: module() | GenServer.server() | {:agent_server, GenServer.server()},
          input: Spectre.Input.t(),
          interaction: String.t() | nil,
          receipt: Spectre.Pulse.Receipt.t()
        }
end
