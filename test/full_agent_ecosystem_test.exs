defmodule Spectre.Pulse.FullAgentEcosystemTest.Model do
  @moduledoc false

  def complete(prompt, opts) do
    if pid = Keyword.get(opts, :test_pid) do
      send(pid, {:prism_completed, prompt, Keyword.fetch!(opts, :model)})
    end

    {:ok, ~s(Release plan ready.\n<al>RECORD AUDIT SUBJECT="release" DETAIL="ready"</al>)}
  end
end

defmodule Spectre.Pulse.FullAgentEcosystemTest.Actions do
  @moduledoc false

  use SpectreKinetic

  @al ~s(RECORD AUDIT SUBJECT="release" DETAIL="ready")
  @doc "Records a release audit decision."
  @spec record(String.t(), String.t()) :: {:ok, String.t()}
  def record(subject, detail) do
    if pid = Process.whereis(Spectre.Pulse.FullAgentEcosystemTest.Probe) do
      send(pid, {:kinetic_executed, subject, detail})
    end

    {:ok, "audit recorded for #{subject}:#{detail}"}
  end
end

defmodule Spectre.Pulse.FullAgentEcosystemTest.LensProtocol do
  @moduledoc false

  @behaviour SpectreLens.Protocol

  alias SpectreLens.Browser.Instance
  alias SpectreLens.PageMap
  alias SpectreLens.Region
  alias SpectreLens.Runtime
  alias SpectreLens.Tab

  @impl true
  def new_tab(%Instance{} = instance, opts) do
    id = "release-tab-#{System.unique_integer([:positive, :monotonic])}"
    send(instance.owner, {:lens_tab_opened, instance.id, id})

    {:ok,
     %Tab{
       id: id,
       target_id: id,
       handle: %{owner: instance.owner},
       protocol: __MODULE__,
       instance_id: instance.id,
       url_policy: SpectreLens.URLPolicy.take_options(opts)
     }}
  end

  @impl true
  def close_tab(%Tab{} = tab) do
    send(tab.handle.owner, {:lens_tab_closed, tab.instance_id, tab.id})
    if is_pid(tab.runtime), do: Runtime.release_tab(tab.runtime, tab)
    :ok
  end

  @impl true
  def command(_tab, method, params, _opts), do: {:ok, %{method: method, params: params}}

  @impl true
  def navigate(%Tab{} = tab, url, _opts) do
    send(tab.handle.owner, {:lens_navigated, tab.id, url})
    :ok
  end

  @impl true
  def evaluate(_tab, expression, _opts), do: {:ok, %{expression: expression}}

  @impl true
  def url(_tab), do: {:ok, "https://release.test/status"}

  @impl true
  def title(_tab), do: {:ok, "Release status"}

  @impl true
  def html(_tab, _opts), do: {:ok, "<main><h1>Release ready</h1></main>"}

  @impl true
  def markdown(_tab, _opts), do: {:ok, "# Release ready"}

  @impl true
  def semantic_tree(_tab, _opts),
    do: {:ok, %{"nodes" => [%{"role" => "main", "name" => "Release ready"}]}}

  @impl true
  def interactive_elements(_tab, _opts), do: {:ok, []}

  @impl true
  def structured_data(_tab, _opts), do: {:ok, %{"status" => "ready"}}

  @impl true
  def page_map(_tab, _opts) do
    {:ok,
     %PageMap{
       description: "The release status page reports ready.",
       regions: [
         %Region{
           id: "release",
           kind: :main,
           purpose: :content_section,
           text: "Release ready",
           selector: "main"
         }
       ]
     }}
  end

  @impl true
  def focus(tab, _ref, opts), do: page_map(tab, opts)

  @impl true
  def links(_tab, _opts),
    do: {:ok, [%{"href" => "https://release.test/notes", "text" => "Release notes"}]}

  @impl true
  def forms(_tab, _opts), do: {:ok, []}

  @impl true
  def screenshot(_tab, _opts), do: {:ok, "release-png"}

  @impl true
  def pdf(_tab, _opts), do: {:ok, "release-pdf"}

  @impl true
  def click(_tab, _ref, _opts), do: :ok

  @impl true
  def fill(_tab, _ref, _value, _opts), do: :ok

  @impl true
  def submit(_tab, _ref, _fields, _opts), do: :ok

  @impl true
  def wait_for_selector(_tab, _selector, _opts), do: :ok

  @impl true
  def wait_for_navigation(_tab, callback, _opts) do
    callback.()
    :ok
  end

  @impl true
  def scroll(_tab, _opts), do: :ok
end

defmodule Spectre.Pulse.FullAgentEcosystemTest.LensBackend do
  @moduledoc false

  @behaviour SpectreLens.Browser

  alias Spectre.Pulse.FullAgentEcosystemTest.LensProtocol
  alias SpectreLens.Browser.Instance

  @impl true
  def default_protocol, do: LensProtocol

  @impl true
  def start_instance(index, opts) do
    owner = Keyword.get(opts, :test_pid, self())
    send(owner, {:lens_instance_started, index})

    {:ok,
     %Instance{
       id: index,
       backend: __MODULE__,
       protocol: Keyword.fetch!(opts, :protocol),
       owner: owner,
       metadata: %{engine: :ecosystem_test}
     }}
  end

  @impl true
  def stop_instance(%Instance{id: id, owner: owner}) do
    send(owner, {:lens_instance_stopped, id})
    :ok
  end

  @impl true
  def max_tabs(_instance, opts), do: Keyword.get(opts, :max_tabs_per_instance, 2)
end

defmodule Spectre.Pulse.FullAgentEcosystemTest.BeamAdapter do
  @moduledoc false

  @behaviour Spectre.Beam.Channel

  alias Spectre.Beam.Receipt

  @impl true
  def capabilities(_opts), do: MapSet.new([:text])

  @impl true
  def decode(_event, _opts), do: {:error, :inbound_not_used}

  @impl true
  def deliver(outbound, opts) do
    send(Keyword.fetch!(opts, :test_pid), {:beam_delivered, outbound})

    {:ok,
     Receipt.accepted(outbound,
       provider_message_id: "beam-#{outbound.idempotency_key}"
     )}
  end
end

defmodule Spectre.Pulse.FullAgentEcosystemTest.PulseDirectory do
  @moduledoc false

  @behaviour Spectre.Pulse.Directory

  alias Spectre.Pulse.FullAgentEcosystemTest.PulseTransport

  @impl true
  def resolve(:operations, _opts), do: {:ok, "spectre://ecosystem/operations"}

  @impl true
  def routes(address, opts) do
    [
      %{
        id: "full-agent-route",
        address: address,
        transport: PulseTransport,
        target: Keyword.fetch!(opts, :test_pid)
      }
    ]
  end
end

defmodule Spectre.Pulse.FullAgentEcosystemTest.PulseTransport do
  @moduledoc false

  @behaviour Spectre.Pulse.Transport

  alias Spectre.Pulse.Receipt

  @impl true
  def deliver(route, envelope, _opts) do
    send(route.target, {:pulse_delivered, envelope})

    {:ok,
     Receipt.accepted(envelope.id,
       via: :full_agent_test,
       route_id: route.id
     )}
  end
end

defmodule Spectre.Pulse.FullAgentEcosystemTest.Stack do
  @moduledoc false

  alias Spectre.Pulse.FullAgentEcosystemTest.Actions
  alias Spectre.Pulse.FullAgentEcosystemTest.BeamAdapter
  alias Spectre.Pulse.FullAgentEcosystemTest.LensBackend
  alias Spectre.Pulse.FullAgentEcosystemTest.Model
  alias Spectre.Pulse.FullAgentEcosystemTest.PulseDirectory
  alias Spectre.Pulse.FullAgentEcosystemTest.PulseTransport

  use Spectre.Stack, id: :full_agent_ecosystem

  install Spectre.Prism do
    provider(:local, Model)
    model(:fast, id: "ecosystem-model")
    default(:fast)
    selector(Spectre.Prism.Selector.Rules)
  end

  install(Spectre.Kinetic,
    mode: :closed_moves,
    actions: Actions,
    modes: [record: :write]
  )

  install Spectre.Mnemonic, namespace: :full_agent_ecosystem do
    isolate_by([:agent, :conversation])
  end

  install(Spectre.Directive)

  install Spectre.Lens do
    backend(LensBackend,
      instances: 1,
      max_tabs_per_instance: 2,
      network_policy: :any
    )
  end

  install Spectre.Beam do
    channel(:notifications,
      adapter: BeamAdapter,
      type: :test,
      capabilities: [:text]
    )
  end

  install Spectre.Pulse do
    transport(:full_agent_test, PulseTransport)
    directory(PulseDirectory)
  end
end

defmodule Spectre.Pulse.FullAgentEcosystemTest.Callbacks do
  alias Spectre.Pulse.FullAgentEcosystemTest.Stack
  use Spectre.Server, tools: Stack

  def handle_flow({:ecosystem, :protocol}, _input, ctx),
    do: pulse(ctx, {:protocol}, on_result: :protocol)

  def handle_result(:protocol, {:ok, protocol}, ctx),
    do: respond(ctx, protocol.name)

  def handle_result(tag, result, ctx), do: super(tag, result, ctx)
end

defmodule Spectre.Pulse.FullAgentEcosystemTest.Agent do
  use Spectre.Agent,
    stack: Spectre.Pulse.FullAgentEcosystemTest.Stack,
    server: Spectre.Pulse.FullAgentEcosystemTest.Callbacks

  flow :ecosystem do
    on(:protocol, regex: ~r/^protocol$/)
  end
end

defmodule Spectre.Pulse.FullAgentEcosystemTest do
  use ExUnit.Case, async: false

  alias Spectre.Beam.Store, as: BeamStore
  alias Spectre.Pulse.FullAgentEcosystemTest.Agent
  alias Spectre.Pulse.FullAgentEcosystemTest.Probe
  alias Spectre.Pulse.FullAgentEcosystemTest.Stack
  alias Spectre.Stack.Definition
  alias Spectre.Stack.Runtime
  alias SpectreDirective.Request

  setup do
    mnemonic_namespace = "full_agent_ecosystem"

    mnemonic_root =
      Path.join(
        System.tmp_dir!(),
        "spectre-pulse-full-agent-#{System.unique_integer([:positive])}"
      )

    Application.put_env(:spectre_mnemonic, :namespace, mnemonic_namespace)
    Application.put_env(:spectre_mnemonic, :data_root, mnemonic_root)

    for application <- [
          :spectre_beam,
          :spectre_directive,
          :spectre_kinetic,
          :spectre_lens,
          :spectre_mnemonic,
          :spectre_prism
        ] do
      assert {:ok, _started} = Application.ensure_all_started(application)
    end

    Process.register(self(), Probe)
    :ok = BeamStore.reset()

    on_exit(fn ->
      if Enum.any?(Application.started_applications(), &(elem(&1, 0) == :spectre_mnemonic)) do
        Application.stop(:spectre_mnemonic)
      end

      Application.delete_env(:spectre_mnemonic, :namespace)
      Application.delete_env(:spectre_mnemonic, :data_root)
      File.rm_rf!(mnemonic_root)
    end)

    {:ok, mnemonic_namespace: mnemonic_namespace}
  end

  test "Pulse responds from an AgentServer with the complete ecosystem Stack" do
    assert Enum.map(Definition.fetch!(Stack).installations, fn installation ->
             {installation.package.id, installation.package.version}
           end) == [
             prism: app_version(:spectre_prism),
             kinetic: app_version(:spectre_kinetic),
             mnemonic: app_version(:spectre_mnemonic),
             directive: app_version(:spectre_directive),
             lens: app_version(:spectre_lens),
             beam: app_version(:spectre_beam),
             pulse: app_version(:spectre_pulse)
           ]

    assert {:ok, stack_runtime} =
             Runtime.start_link(
               Stack,
               packages: [lens: [test_pid: self()]]
             )

    assert_receive {:lens_instance_started, 1}

    {:ok, server} = Spectre.Server.start_link(agent: Agent, consumer: self())
    assert {:ok, interaction} = Spectre.Server.input(server, "protocol")

    assert_receive {Spectre.Server, ^server, {:response, ^interaction, "spectre-pulse", _}},
                   2_000

    assert {:ok, %{options: []}} = Spectre.Directive.config(Agent)

    assert {:ok, directive} =
             Spectre.Directive.new(
               goal: "Validate the release",
               mode: :autonomous,
               execution: :manual
             )

    assert {:request, %Request{kind: :reason}, _directive} =
             Spectre.Directive.next(directive)

    GenServer.stop(stack_runtime)
  end

  defp app_version(app), do: app |> Application.spec(:vsn) |> List.to_string()
end
