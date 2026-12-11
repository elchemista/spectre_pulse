defmodule PulseGIPExample.MixProject do
  use Mix.Project

  def project do
    [
      app: :pulse_gip_example,
      version: "0.1.0",
      elixir: "~> 1.19",
      deps: [
        {:spectre_pulse, path: "../.."},
        {:ex_gip,
         path: System.get_env("SPECTRE_PULSE_EX_GIP_PATH", "../../../../personal/ex_gip")}
      ]
    ]
  end
end
