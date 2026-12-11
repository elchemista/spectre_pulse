defmodule Spectre.Pulse.OperationsMonitoringTest.Activity do
  use Spectre.Activity

  def handle_start(_args, ctx),
    do: await_input(ctx, :reply, prompt: "Continue?", timeout: :infinity)
end

defmodule Spectre.Pulse.OperationsMonitoringTest.Stack do
  use Spectre.Stack
  activity(:review, Spectre.Pulse.OperationsMonitoringTest.Activity)
end

defmodule Spectre.Pulse.OperationsMonitoringTest.Callbacks do
  use Spectre.Server

  def handle_call({:review, key}, _from, ctx),
    do: {:reply, :ok, start_activity(ctx, :review, %{key: key})}

  def handle_call(call, from, ctx), do: super(call, from, ctx)
end

defmodule Spectre.Pulse.OperationsMonitoringTest.Agent do
  @moduledoc false

  use Spectre.Agent,
    stack: Spectre.Pulse.OperationsMonitoringTest.Stack,
    server: Spectre.Pulse.OperationsMonitoringTest.Callbacks

  use Spectre.Pulse

  pulsing do
    identity("spectre://operations-monitoring/agent")
  end
end

defmodule Spectre.Pulse.OperationsMonitoringTest.Endpoint do
  @moduledoc false
end

defmodule Spectre.Pulse.OperationsMonitoringTest do
  use ExUnit.Case, async: false

  alias Spectre.Pulse.AgentDescriptor
  alias Spectre.Pulse.ConnectionRegistry
  alias Spectre.Pulse.Error
  alias Spectre.Pulse.Monitoring
  alias Spectre.Pulse.Monitoring.Subscription
  alias Spectre.Pulse.Operations
  alias Spectre.Pulse.Operations.Request
  alias Spectre.Pulse.Operations.View, as: OperationsView
  alias Spectre.Pulse.Phoenix.Socket
  alias Spectre.Pulse.WireValue
  alias Spectre.Server

  alias __MODULE__.Agent
  alias __MODULE__.Endpoint

  setup do
    ConnectionRegistry.clear_configuration(self())
    subject = "operations-monitoring-#{System.unique_integer([:positive])}"
    {:ok, descriptor} = AgentDescriptor.for_agent(Agent)
    on_exit(fn -> ConnectionRegistry.clear_configuration(self()) end)
    %{descriptor: descriptor, subject: subject}
  end

  defp reviews(context, submitters \\ []) do
    {:ok, server} =
      Spectre.summon(
        agent: Agent,
        subject: context.subject,
        consumer: self(),
        submitters: submitters
      )

    on_exit(fn -> stop_process(server) end)

    refs =
      for key <- ["first", "second"] do
        assert :ok = GenServer.call(server, {:review, key})
        assert_receive {Server, ^server, {:activity, %{ref: ref}, {:waiting_input, _}}}, 2_000
        ref
      end

    {server, refs}
  end

  test "lists bounded Activity identities without runtime state", context do
    reviews(context)
    assert {:ok, snapshot} = Spectre.Pulse.operations(Agent, context.subject)
    assert snapshot["capability"] == "agent.operations.list"
    assert snapshot["scope"] == Operations.scope()
    assert snapshot["counts"] == %{"total" => 2, "activity" => 2}
    assert snapshot["agent_address"] == context.descriptor.address
    assert Enum.all?(snapshot["operations"], &(&1["kind"] == "activity"))
    refute Enum.any?(snapshot["operations"], &Map.has_key?(&1, "state"))

    assert {:ok, limited} =
             Spectre.Pulse.operations(Agent, context.subject,
               kinds: [:activity],
               max_collection_entries: 1
             )

    assert length(limited["operations"]) == 1
    assert limited["truncated"]
  end

  test "bounds projected strings and excludes private fields" do
    assert {:ok, request} = Request.new(max_binary_bytes: 4)
    view = %{ref: "r", key: "ééé", private: "hidden"}
    assert {wire, fields} = OperationsView.to_wire(view, request)
    assert wire["key"] == "éé"
    assert "key" in fields
    refute Map.has_key?(wire, "private")
    assert {:ok, _json} = Jason.encode(wire)
  end

  test "encodes uncommon published values within every wire limit" do
    limits = %{max_binary_bytes: 3, max_collection_entries: 1, max_depth: 1}

    assert {"é", true} = WireValue.encode("éé", limits)
    assert {pid, false} = WireValue.encode(self(), limits)
    assert pid == inspect(self())
    assert {reference, false} = WireValue.encode(make_ref(), limits)
    assert String.starts_with?(reference, "#Reference<")
    assert {["one"], true} = WireValue.encode({:one, :two}, limits)

    assert {%{"nested" => "[truncated:max_depth]"}, true} =
             WireValue.encode(%{nested: %{value: 1}}, %{limits | max_binary_bytes: 10})

    assert {%{"{1, 2}" => "value"}, false} =
             WireValue.encode(%{{1, 2} => :value}, %{limits | max_depth: 2})

    assert {encoded_function, false} = WireValue.encode(fn -> :ok end, limits)
    assert String.starts_with?(encoded_function, "#Function<")
  end

  test "excludes terminal Activities unless requested", context do
    {server, [ref, _]} = reviews(context)
    assert {:ok, _} = Server.cancel_activity(server, ref)
    assert_receive {Server, ^server, {:activity, %{ref: ^ref}, :cancelled}}, 2_000

    assert {:ok, %{"counts" => %{"total" => 1}}} =
             Spectre.Pulse.operations(Agent, context.subject)

    assert {:ok, %{"operations" => rows}} =
             Spectre.Pulse.operations(Agent, context.subject, include_terminal: true)

    assert Enum.any?(rows, &(&1["status"] == "cancelled"))
  end

  test "enforces operation scopes, exposure and closed request options", context do
    connection = open_connection(context.descriptor, [Operations.scope()], [])

    assert {:error, %Error{reason: :agent_not_exposed_on_connection}} =
             Spectre.Pulse.operations(context.descriptor.address, context.subject,
               connection: connection.id
             )

    assert {:error, %Error{reason: :invalid_operations_options}} =
             Spectre.Pulse.operations(Agent, context.subject, internal_state: true)

    assert {:error, %Error{reason: :invalid_operations_kinds}} =
             Spectre.Pulse.operations(Agent, context.subject, kinds: ["controller"])

    assert {:error, %Error{reason: {:invalid_operations_limit, :max_depth}}} =
             Spectre.Pulse.operations(Agent, context.subject, max_depth: 9)

    assert {:error, %Error{reason: {:invalid_operations_limit, :max_binary_bytes}}} =
             Spectre.Pulse.operations(Agent, context.subject, max_binary_bytes: 65_537)

    assert {:error, %Error{reason: :invalid_operations_options}} =
             Request.new(:not_a_keyword)

    assert {:error, %Error{reason: :invalid_operations_kinds}} = Request.new(kinds: [])

    assert {:error, %Error{reason: :invalid_operations_include_terminal}} =
             Request.new(include_terminal: "yes")

    assert {:error, %Error{reason: :invalid_operations_instance_registry}} =
             Request.new(instance_registry: "private")

    assert {:error, %Error{reason: :invalid_operations_target}} =
             Spectre.Pulse.operations({:invalid, :target}, context.subject)

    assert {:error, %Error{reason: :invalid_operations_subject}} =
             Spectre.Pulse.operations(Agent, fn -> :invalid end)

    assert {:error, %Error{reason: :instance_not_found}} =
             Spectre.Pulse.operations(Agent, {:missing, context.subject})

    assert {:error, %Error{reason: :unknown_connection}} =
             Spectre.Pulse.operations(context.descriptor.address, context.subject,
               connection: :missing
             )
  end

  test "streams and disables Activity monitoring through Phoenix", context do
    scopes = [Operations.scope(), Monitoring.operations_scope()]
    configure_phoenix_connection(context.descriptor, scopes)

    transport_info = %{
      endpoint: Endpoint,
      transport: :websocket,
      params: %{"token" => "operations-token"},
      connect_info: %{peer_data: %{address: {127, 0, 0, 1}}}
    }

    assert {:ok, pending} = Socket.connect(transport_info, connection: :operations_studio)
    assert {:ok, state} = Socket.init(pending)
    reviews(context, [state.monitoring])
    assert_receive {:spectre_pulse_manifest, _connection_id}

    enable =
      Jason.encode!(%{
        "pulse" => "connection",
        "version" => 1,
        "type" => "agent.operations.monitor.enable",
        "request_id" => "activity-liveview",
        "agent_address" => context.descriptor.address,
        "subject" => context.subject,
        "interval_ms" => 250,
        "duration_ms" => 1_000,
        "kinds" => ["activity"]
      })

    assert {:reply, :ok, {:text, enabled_frame}, state} =
             Socket.handle_in({enable, opcode: :text}, state)

    assert {:ok,
            %{
              "type" => "agent.operations.monitor.enabled",
              "monitor" => "operations",
              "request_id" => "activity-liveview",
              "subscription_id" => subscription_id,
              "sequence" => 0,
              "snapshot" => %{"counts" => %{"total" => 2}}
            }} = Jason.decode(enabled_frame)

    assert [%{"subscription_id" => ^subscription_id}] =
             Spectre.Pulse.operation_monitoring_subscriptions(state.connection.id)

    assert_receive {:spectre_pulse_monitoring, update}, 500

    assert {:push, {:text, update_frame}, state} =
             Socket.handle_info({:spectre_pulse_monitoring, update}, state)

    assert {:ok,
            %{
              "type" => "agent.operations.monitor.update",
              "subscription_id" => ^subscription_id,
              "sequence" => 1,
              "snapshot" => %{"operations" => operations}
            }} = Jason.decode(update_frame)

    assert length(operations) == 2

    disable =
      Jason.encode!(%{
        "pulse" => "connection",
        "version" => 1,
        "type" => "agent.operations.monitor.disable",
        "subscription_id" => subscription_id
      })

    assert {:reply, :ok, {:text, disabled_frame}, state} =
             Socket.handle_in({disable, opcode: :text}, state)

    assert {:ok,
            %{
              "type" => "agent.operations.monitor.disabled",
              "subscription_id" => ^subscription_id
            }} = Jason.decode(disabled_frame)

    assert Spectre.Pulse.operation_monitoring_subscriptions(state.connection.id) == []
    refute_receive {:spectre_pulse_monitoring, %{"subscription_id" => ^subscription_id}}, 350
    assert :ok = Socket.terminate(:closed, state)
  end

  test "requires both operation read and stream scopes", context do
    read_only = open_connection(context.descriptor, [Operations.scope()])
    session = start_session(read_only.id)

    assert {:error,
            %Error{
              reason: {:connection_scope_required, "agent.operations.stream"}
            }} = Monitoring.enable_operations(session, monitor_request(context))

    GenServer.stop(session)
    :ok = ConnectionRegistry.close(read_only.id)

    stream_only = open_connection(context.descriptor, [Monitoring.operations_scope()])
    session = start_session(stream_only.id)

    assert {:error,
            %Error{
              reason: {:connection_scope_required, "agent.operations.read"}
            }} = Monitoring.enable_operations(session, monitor_request(context))
  end

  test "rejects malformed operations subscriptions without creating state", context do
    scopes = [Operations.scope(), Monitoring.operations_scope()]
    connection = open_connection(context.descriptor, scopes)
    session = start_session(connection.id)
    request = monitor_request(context)

    assert {:error, %Error{reason: :operations_monitor_agent_address_required}} =
             Monitoring.enable_operations(session, Map.delete(request, "agent_address"))

    assert {:error, %Error{reason: :operations_monitor_subject_required}} =
             Monitoring.enable_operations(session, Map.delete(request, "subject"))

    assert {:error, %Error{reason: :invalid_operations_monitor_request_id}} =
             Monitoring.enable_operations(session, Map.put(request, "request_id", ""))

    assert {:error, %Error{reason: :invalid_operations_monitor_interval}} =
             Monitoring.enable_operations(session, Map.put(request, "interval_ms", 249))

    assert {:error, %Error{reason: :invalid_operations_monitor_duration}} =
             Monitoring.enable_operations(session, Map.put(request, "duration_ms", 3_600_001))

    assert {:error, %Error{reason: :invalid_operations_monitor_request}} =
             Monitoring.enable_operations(session, [:not, :a, :map])

    assert {:error, %Error{reason: :invalid_monitor_kind}} =
             Subscription.new(:unknown, connection.id, request, connection: connection.id)

    assert Spectre.Pulse.operation_monitoring_subscriptions(connection.id) == []
  end

  defp monitor_request(context) do
    %{
      "agent_address" => context.descriptor.address,
      "subject" => context.subject,
      "interval_ms" => 250
    }
  end

  defp open_connection(descriptor, scopes, agents \\ :default) do
    agents = if agents == :default, do: [descriptor.module], else: agents

    assert :ok =
             ConnectionRegistry.configure(
               self(),
               [[id: :operations, transport: :websocket, agents: agents, scopes: scopes]],
               [descriptor]
             )

    assert {:ok, connection} =
             ConnectionRegistry.open(:operations,
               owner: self(),
               principal: %{id: "studio", scopes: scopes}
             )

    connection
  end

  defp configure_phoenix_connection(descriptor, scopes) do
    authenticator = fn credential, _context ->
      if get_in(credential, [:params, "token"]) == "operations-token",
        do: {:ok, %{id: "studio", kind: :studio, scopes: scopes}},
        else: {:error, :invalid_token}
    end

    authorizer = fn _principal, _request -> {:ok, granted_scopes: scopes} end

    assert :ok =
             ConnectionRegistry.configure(
               self(),
               [
                 [
                   id: :operations_studio,
                   transport: :websocket,
                   agents: [descriptor.module],
                   authenticate: authenticator,
                   authorize: authorizer,
                   scopes: scopes
                 ]
               ],
               [descriptor]
             )
  end

  defp start_session(connection_id) do
    assert {:ok, session} =
             Monitoring.start_link(connection: connection_id, sink: self())

    on_exit(fn ->
      stop_process(session)
    end)

    session
  end

  defp stop_process(pid) do
    if Process.alive?(pid), do: GenServer.stop(pid, :normal)
  catch
    :exit, _reason -> :ok
  end
end
