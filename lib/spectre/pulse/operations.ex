defmodule Spectre.Pulse.Operations do
  @moduledoc """
  Read-only Activity observability for a live AgentServer.

  Pulse reads Activity identities through `Spectre.Server.activities/2`. The sampling
  process must be the Server consumer or an authorized submitter. Remote callers
  also need the `agent.operations.read` scope and access to the exposed Agent.
  """

  alias Spectre.Pulse.Error
  alias Spectre.Pulse.InstanceTarget
  alias Spectre.Pulse.Operations.Request
  alias Spectre.Pulse.Operations.View

  @scope "agent.operations.read"

  @type target :: module() | Spectre.AgentRef.t() | String.t()

  @doc "Returns the authorization scope required to list Activity views."
  @spec scope() :: String.t()
  def scope, do: @scope

  @doc """
  Returns bounded, transport-safe Activity views for one AgentServer.

  Terminal Activities are excluded by default. Use `include_terminal: true` to
  include them, or `kinds: [:activity]` to narrow the result.
  """
  @spec list(target(), term(), keyword()) :: {:ok, map()} | {:error, Error.t()}
  def list(target, subject, opts \\ []) do
    with {:ok, request} <- Request.new(opts),
         {:ok, resolved} <-
           InstanceTarget.resolve(
             target,
             subject,
             request.connection,
             request.instance_registry,
             @scope,
             :operations
           ),
         {:ok, views} <- fetch_views(resolved.pid) do
      {:ok, snapshot(resolved, views, request)}
    end
  rescue
    exception ->
      {:error,
       Error.not_sent(:inbound, :operations_list_failed,
         cause: exception,
         details: %{operation: :operations_list}
       )}
  catch
    :exit, _reason -> {:error, Error.not_sent(:routing, :agent_instance_unavailable)}
  end

  @spec fetch_views(pid()) :: {:ok, [Spectre.Server.activity_identity()]} | {:error, Error.t()}
  defp fetch_views(instance) do
    case Spectre.Server.activities(instance) do
      {:ok, views} when is_list(views) -> {:ok, views}
      {:error, reason} -> {:error, Error.not_sent(:inbound, {:operations_unavailable, reason})}
    end
  end

  @spec snapshot(InstanceTarget.t(), [Spectre.Server.activity_identity()], Request.t()) :: map()
  defp snapshot(target, views, request) do
    selected = Enum.filter(views, &selected?(&1, request))
    limited = Enum.take(selected, request.max_collection_entries)

    {operations, truncated_fields} =
      Enum.map_reduce(limited, %{}, fn view, truncated ->
        {wire, fields} = View.to_wire(view, request)
        {wire, if(fields == [], do: truncated, else: Map.put(truncated, view.ref, fields))}
      end)

    %{
      "schema_version" => 1,
      "capability" => "agent.operations.list",
      "scope" => @scope,
      "agent_address" => target.address,
      "instance_ref" => target.ref.key,
      "sampled_at_unix_ms" => System.system_time(:millisecond),
      "operations" => operations,
      "counts" => counts(selected),
      "truncated" => length(selected) > length(limited),
      "truncated_fields" => truncated_fields,
      "filters" => %{
        "kinds" => Enum.map(request.kinds, &Atom.to_string/1),
        "include_terminal" => request.include_terminal
      },
      "limits" => %{
        "max_binary_bytes" => request.max_binary_bytes,
        "max_collection_entries" => request.max_collection_entries,
        "max_depth" => request.max_depth
      }
    }
  end

  @spec selected?(Spectre.Server.activity_identity(), Request.t()) :: boolean()
  defp selected?(view, request) do
    request.include_terminal or view.status in [:reserved, :starting, :running]
  end

  @spec counts([Spectre.Server.activity_identity()]) :: map()
  defp counts(views) do
    %{
      "total" => length(views),
      "activity" => length(views)
    }
  end
end
