alias Hailstorm.MetricsSummary
alias Hailstorm.Scenario
alias Hailstorm.Scenarios.GenericLobbyScenario
alias Hailstorm.Scenarios.LobbyBrowserScaleScenario
alias Hailstorm.Tachyon

defmodule Hailstorm.BenchProcMetrics do
  @moduledoc false

  def read(nil), do: nil
  def read(""), do: nil

  def read(pid_str) do
    pid = String.trim(pid_str)

    with {:ok, stat} <- File.read("/proc/#{pid}/stat"),
         {:ok, status} <- File.read("/proc/#{pid}/status") do
      {utime, stime} = parse_cpu_ticks(stat)
      rss_kb = parse_status_kb(status, "VmRSS:")
      hwm_kb = parse_status_kb(status, "VmHWM:")

      %{
        cpu_ticks: utime + stime,
        rss_mb: Float.round(rss_kb / 1024.0, 1),
        peak_rss_mb: Float.round(hwm_kb / 1024.0, 1)
      }
    else
      _err -> nil
    end
  end

  def format_delta(nil, _after_m, _soak_s), do: ""
  def format_delta(_before_m, nil, _soak_s), do: ""

  def format_delta(before_m, after_m, soak_s) do
    # Linux USER_HZ is 100 ticks/sec
    cpu_s = Float.round((after_m.cpu_ticks - before_m.cpu_ticks) / 100.0, 2)
    avg_cores = Float.round(cpu_s / max(soak_s, 0.001), 2)
    rss_delta = Float.round(after_m.rss_mb - before_m.rss_mb, 1)
    soak_r = Float.round(soak_s, 1)
    rss_line = "#{before_m.rss_mb} MB -> #{after_m.rss_mb} MB (delta #{rss_delta} MB)"

    """

    #### Teiserver BEAM Process Metrics (Steady-State Soak)

    - **CPU time consumed:** #{cpu_s} cpu-s over #{soak_r}s (avg **#{avg_cores} cores**)
    - **Memory (RSS):** #{rss_line}
    - **Peak RSS:** **#{after_m.peak_rss_mb} MB**
    """
  end

  defp parse_cpu_ticks(stat) do
    # Strip "(comm)" which can contain spaces/parens
    [_prefix, rest] = String.split(stat, ") ", parts: 2)
    fields = String.split(rest, " ")
    # After ") ", field 0 is state (#3), so utime (#14) is index 11, stime (#15) is index 12
    utime = fields |> Enum.at(11) |> String.to_integer()
    stime = fields |> Enum.at(12) |> String.to_integer()
    {utime, stime}
  end

  defp parse_status_kb(status, prefix) do
    status
    |> String.split("\n")
    |> Enum.find_value(0, fn line ->
      if String.starts_with?(line, prefix) do
        line |> String.split() |> Enum.at(1) |> String.to_integer()
      end
    end)
  end
end

scenario_name = System.get_env("BENCH_SCENARIO", "lobby_browser_scale")
soak_ms = System.get_env("BENCH_SOAK_MS", "30000") |> String.to_integer()
tei_pid = System.get_env("TEISERVER_BEAM_PID")

check_url = Tachyon.server_url("check")
resp = Req.get!(check_url)

if resp.status != 200 do
  raise "Teiserver /hailstorm/check failed with status #{resp.status}: #{inspect(resp.body)}"
end

{scenario_mod, config_line} =
  case scenario_name do
    "generic_lobby" ->
      {GenericLobbyScenario, "GenericLobbyScenario (soak=#{soak_ms}ms)"}

    "lobby_browser_scale" ->
      lobbies = System.get_env("BENCH_LOBBIES", "50")
      browsers = System.get_env("BENCH_BROWSERS", "500")
      churn_ms = System.get_env("BENCH_CHURN_INTERVAL_MS", "500")
      resub_ms = System.get_env("BENCH_RESUBSCRIBE_MS", "15000")
      ramp_ms = System.get_env("BENCH_RAMP_MS", "10000")

      info =
        "LobbyBrowserScaleScenario (lobbies=#{lobbies}, browsers=#{browsers}, " <>
          "churn=#{churn_ms}ms, resub=#{resub_ms}ms, ramp=#{ramp_ms}ms, soak=#{soak_ms}ms)"

      {LobbyBrowserScaleScenario, info}
  end

ramp_summary_handle = MetricsSummary.start("ci-ramp")
{:ok, _pid} = Scenario.start_scenario(scenario_mod)

if scenario_mod == LobbyBrowserScaleScenario do
  deadline = :erlang.monotonic_time(:millisecond) + 120_000

  wait_ready = fn wait_fn ->
    stats =
      scenario_mod.scenario().name
      |> Scenario.System.via_scenario_name()
      |> GenServer.call(:stats, 10_000)

    now = :erlang.monotonic_time(:millisecond)

    if (stats.lobbies_created >= stats.lobbies_target and
          stats.browsers_subscribed >= stats.browsers_target) or now >= deadline do
      IO.puts(
        "Ready for steady-state soak: lobbies=#{stats.lobbies_created}/#{stats.lobbies_target}, " <>
          "browsers=#{stats.browsers_subscribed}/#{stats.browsers_target}"
      )
    else
      Process.sleep(500)
      wait_fn.(wait_fn)
    end
  end

  wait_ready.(wait_ready)
end

ramp_summary = MetricsSummary.stop(ramp_summary_handle)

# Steady-state soak measurement window
beam_before = Hailstorm.BenchProcMetrics.read(tei_pid)
soak_handle = MetricsSummary.start("ci-soak")
soak_started_ms = :erlang.monotonic_time(:millisecond)

Process.sleep(soak_ms)

soak_elapsed_s = (:erlang.monotonic_time(:millisecond) - soak_started_ms) / 1_000.0
soak_summary = MetricsSummary.stop(soak_handle)
beam_after = Hailstorm.BenchProcMetrics.read(tei_pid)

Scenario.stop_scenario(scenario_mod.scenario().name)

beam_section = Hailstorm.BenchProcMetrics.format_delta(beam_before, beam_after, soak_elapsed_s)

report = """
## Benchmark: #{config_line}

### Phase A — Ramp / Subscribe Burst
#{MetricsSummary.format_markdown(ramp_summary)}

### Phase B — Steady-State Soak (#{Float.round(soak_elapsed_s, 1)}s)
#{MetricsSummary.format_markdown(soak_summary)}
#{beam_section}
"""

IO.puts(report)

case System.get_env("GITHUB_STEP_SUMMARY") do
  nil -> :ok
  "" -> :ok
  path -> File.write!(path, report <> "\n", [:append])
end

if soak_summary.requests_completed == 0 and ramp_summary.requests_completed == 0 do
  raise "Benchmark completed 0 requests"
end
