defmodule Spectre.Pulse.StudioOperationsTest do
  use ExUnit.Case, async: false

  alias Spectre.Pulse.{AgentDescriptor, Codec.JSON, ConnectionRegistry, Envelope, Studio}
  alias Spectre.Router.SemanticCache

  defmodule Callbacks do
    use Spectre.Server

    def handle_flow({:cache, :help}, _input, ctx), do: respond(ctx, "Help")
    def handle_flow(route, input, ctx), do: super(route, input, ctx)
  end

  defmodule Activity do
    use Spectre.Activity, id: :studio_inspection
  end

  defmodule Agent do
    use Spectre.Agent, server: Callbacks
    use Spectre.Pulse

    activity(Activity, as: :inspection)

    pulsing do
      identity("spectre://studio-tests/agent")
    end

    flow :cache do
      on(:help, regex: ~r/^help$/)
    end
  end

  setup do
    owner = self()
    scopes = Studio.scopes()
    {:ok, descriptor} = AgentDescriptor.for_agent(Agent)

    :ok =
      ConnectionRegistry.configure(
        owner,
        [[id: :studio_operations, transport: :websocket, scopes: scopes]],
        [descriptor]
      )

    {:ok, connection} =
      ConnectionRegistry.open(:studio_operations,
        owner: owner,
        principal: %{id: "operator", identity: "spectre://studio-tests/operator", scopes: scopes}
      )

    on_exit(fn ->
      ConnectionRegistry.clear_configuration(owner)
      SemanticCache.clear(Agent)
    end)

    %{connection: connection}
  end

  @tag :tmp_dir
  test "journal inspection reads redacted diagnostics for the authenticated subject", ctx do
    store =
      start_supervised!({Spectre.Server.Store.Disk, path: Path.join(ctx.tmp_dir, "coordination")})

    subject = "studio-journal-#{System.unique_integer([:positive])}"

    {:ok, server} =
      Spectre.summon(
        agent: Agent,
        subject: subject,
        identity: %{subject: subject},
        consumer: self(),
        checkpoint: {store, subject},
        gam: [storage: {:disk, Path.join(ctx.tmp_dir, "gam")}],
        assigns: %{secret: "private-studio-diagnostic"}
      )

    on_exit(fn -> Spectre.dismiss(Spectre.Server.Supervisor, server) end)
    assert {:ok, interaction} = Spectre.Server.input(server, "help")
    assert_receive {Spectre.Server, ^server, {:response, ^interaction, "Help", _}}, 2_000

    data = request(ctx.connection, "studio.journal.turns", %{"subject" => " " <> subject <> " "})
    assert data["subject"] == subject

    assert %{"checkpoint" => %{"codec_valid" => true}, "coverage" => coverage} =
             data["diagnostics"]

    assert coverage["source"] == "retained_checkpoint"
    refute Jason.encode!(data) =~ "private-studio-diagnostic"

    assert %{"code" => "instance_not_found"} =
             request(ctx.connection, "studio.journal.turns", %{"subject" => "unknown"}, :error)
  end

  test "compiled activity_mounts retain their provenance in Studio discovery", ctx do
    assert %{
             "count" => 1,
             "activities" => [
               %{
                 "id" => "inspection",
                 "module" => "Spectre.Pulse.StudioOperationsTest.Activity",
                 "origin" => "compiled",
                 "definition_version" => 1
               }
             ]
           } = request(ctx.connection, "studio.activities.list", %{})
  end

  test "promotion requires its own scope and pagination does not repeat cache rows", ctx do
    :ok = SemanticCache.clear(Agent)

    assert {:ok, first} =
             SemanticCache.put("draft alpha", %{label: :help, verified?: false},
               spectre_agent: Agent
             )

    assert {:ok, _second} =
             SemanticCache.put("draft beta", %{label: :help, verified?: false},
               spectre_agent: Agent
             )

    assert %{"count" => 1, "next_offset" => 1, "truncated?" => true} =
             request(ctx.connection, "studio.semantic_cache.examples", %{"limit" => 1})

    assert %{"count" => 1, "offset" => 1, "next_offset" => nil} =
             request(ctx.connection, "studio.semantic_cache.examples", %{
               "limit" => 1,
               "offset" => 1
             })

    assert %{"example" => %{"verified?" => true}} =
             request(ctx.connection, "studio.semantic_cache.verify", %{"example_id" => first.id})

    assert {:ok, %{verified?: true}} = SemanticCache.get_example(Agent, first.id)

    denied = %{ctx.connection | granted_scopes: ["agent.semantic_cache.read"]}

    assert %{"kind" => "authorization", "code" => "connection_scope_required"} =
             request(denied, "studio.semantic_cache.verify", %{"example_id" => first.id}, :error)
  end

  test "malformed Studio data returns correlated request errors", ctx do
    for {operation, data, code} <- [
          {"semantic_cache.examples", [], "invalid_cache_examples_request"},
          {"semantic_cache.examples", %{"source" => "unknown"}, "invalid_semantic_cache_source"},
          {"semantic_cache.update", %{}, "invalid_cache_update"},
          {"semantic_cache.update", %{"example_id" => "id"}, "empty_cache_update"},
          {"semantic_cache.update", %{"example_id" => "id", "text" => " "}, "blank_cache_text"},
          {"semantic_cache.update", %{"example_id" => "id", "text" => 1}, "invalid_cache_text"},
          {"semantic_cache.update", %{"example_id" => "id", "label" => 1}, "invalid_cache_label"},
          {"semantic_cache.verify", %{}, "invalid_example_id"},
          {"journal.turns", [], "invalid_journal_request"},
          {"journal.turns", %{"subject" => " "}, "required"},
          {"journal.turns", %{}, "required"}
        ] do
      assert %{"kind" => "request", "code" => ^code} =
               request(ctx.connection, "studio." <> operation, data, :error)
    end

    assert :not_studio = Studio.handle_frame("invalid json", ctx.connection)

    assert :not_studio =
             Studio.handle_frame(~s({"payload":{"type":"support.message"}}), ctx.connection)
  end

  test "Studio rejects a request to change an application's Activity mounts", ctx do
    assert %{"code" => "activity_mount_not_supported"} =
             request(ctx.connection, "studio.activity.mount", %{"mount" => "inspection"}, :error)
  end

  defp request(connection, type, data, outcome \\ :result) do
    envelope =
      Envelope.new!(
        from: connection.principal.identity,
        to: "spectre://studio-tests/agent",
        act: :request,
        payload: %{type: type, data: data}
      )

    assert {:ok, frame} = JSON.encode(envelope, [])

    assert {:ok, %{status: :accepted, message_id: id}, response_frame} =
             Studio.handle_frame(frame, connection)

    assert id == envelope.id
    assert {:ok, response} = JSON.decode(response_frame, [])
    assert response.relates_to == envelope.id
    assert response.payload.type == type <> "." <> Atom.to_string(outcome)
    response.payload.data
  end
end
