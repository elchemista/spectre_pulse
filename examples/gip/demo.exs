Code.require_file("examples/domains.exs", Mix.Project.deps_paths()[:ex_gip])

defmodule PulseGIPExample.Demo do
  @moduledoc "Recovers a GIP request after a simulated lost Pulse reply."

  alias ExGIP.{Client, Example, Wire}
  alias Spectre.Pulse.Codec.JSON, as: PulseJSON
  alias Spectre.Pulse.GIP

  @alpha %{address: "spectre://alpha/gateway", domain: "https://alpha.example"}
  @beta %{address: "spectre://beta/gateway", domain: "https://beta.example"}
  @edge "alpha-beta"

  @doc "Recovers a signed observation using its original request handle after a lost reply."
  @spec run() :: :ok
  def run do
    keys = Example.keys()
    children = [gateway(:pulse_alpha, @alpha, keys), gateway(:pulse_beta, @beta, keys)]
    {:ok, supervisor} = Supervisor.start_link(children, strategy: :one_for_one)

    try do
      :ok = ExGIP.put_relation(:pulse_beta, Example.doc(@edge, "relation"))
      raw = Example.raw(@edge, "request")
      :ok = ExGIP.put_review(:pulse_beta, raw, Example.facts(@edge))
      exchange(raw)
    after
      Supervisor.stop(supervisor)
    end
  end

  defp exchange(raw) do
    callbacks = [inspect_packet: &inspect_packet/1, interaction: &interaction/1]

    receiver =
      [local: @beta, peer: @alpha, dispatch: &ExGIP.dispatch(:pulse_beta, &1)] ++ callbacks

    round_trip = &loopback(&1, receiver)
    opts = [local: @alpha, peer: @beta, round_trip: round_trip] ++ callbacks
    client = Client.new(:pulse_alpha, {GIP, opts})

    drop_reply = fn envelope ->
      with {:ok, %{payload: %{type: "gip.accepted"}}, _} <- round_trip.(envelope),
           do: {:error, :demo_reply_lost}
    end

    interrupted = Client.new(:pulse_alpha, {GIP, Keyword.put(opts, :round_trip, drop_reply)})

    {:error, {:delivery_failed, handle, {:pulse_round_trip, :demo_reply_lost}}} =
      Client.submit(interrupted, raw)

    IO.puts("1. Pulse trasporta #{handle.id}. Il demo perde la risposta di consegna.")
    {:ok, %{"status" => "received", "sequence" => 1}} = Client.sync(client, handle)
    IO.puts("2. Con lo stesso ID Alpha recupera la ricevuta GIP firmata, received.")

    {:ok, %{"status" => "admitted"}} = ExGIP.advance(:pulse_beta, @alpha.domain, handle.id)
    {:ok, %{"status" => "completed"}} = ExGIP.advance(:pulse_beta, @alpha.domain, handle.id)

    {:ok, %{"status" => "completed", "sequence" => 3, "output" => output}} =
      Client.sync(client, handle)

    IO.puts("3. Beta autorizza ed esegue. Alpha verifica completed con #{JSON.encode!(output)}.")
    {:ok, ^handle} = Client.retry(client, handle)
    {:ok, %{"status" => "completed", "sequence" => 3}} = Client.sync(client, handle)
    IO.puts("4. Il ritentativo restituisce ancora completed, sequenza 3.")
  end

  defp loopback(outgoing, receiver) do
    # This local channel fixes the addresses independently of the envelope.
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
    do: %{authenticated_identity: from.address, target_identity: to.address, binding: :demo}

  defp inspect_packet(bytes) do
    with {:ok, %{body: body}} <- Wire.unpack(bytes), do: Wire.decode(body)
  end

  defp interaction("allocation.request@1.0"), do: :request
  defp interaction(_capability), do: nil

  defp gateway(name, endpoint, keys) do
    options = Example.options(endpoint.domain, keys, ".", store: :ets, name: name)
    Supervisor.child_spec({ExGIP, options}, id: name)
  end
end

PulseGIPExample.Demo.run()
