defmodule Spectre.Pulse.Operations.View do
  @moduledoc false

  alias Spectre.Pulse.Operations.Request
  alias Spectre.Pulse.WireValue

  @spec to_wire(Spectre.Server.activity_identity(), Request.t()) :: {map(), [String.t()]}
  def to_wire(%{ref: ref} = view, %Request{} = request) do
    limits = %{
      max_binary_bytes: request.max_binary_bytes,
      max_collection_entries: request.max_collection_entries,
      max_depth: request.max_depth
    }

    view
    |> Map.take([:key, :parent, :revision, :status])
    |> Map.merge(%{id: ref, kind: :activity})
    |> Enum.reduce({%{}, []}, fn {field, value}, {wire, truncated_fields} ->
      key = Atom.to_string(field)
      {encoded, truncated?} = WireValue.encode(value, limits)
      truncated_fields = if truncated?, do: [key | truncated_fields], else: truncated_fields
      {Map.put(wire, key, encoded), truncated_fields}
    end)
    |> then(fn {wire, truncated_fields} -> {wire, Enum.reverse(truncated_fields)} end)
  end
end
