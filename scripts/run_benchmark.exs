alias Hailstorm.MetricsSummary
alias Hailstorm.Scenario
alias Hailstorm.Scenarios.GenericLobbyScenario
alias Hailstorm.Tachyon

soak_ms =
  System.get_env("BENCH_SOAK_MS", "20000")
  |> String.to_integer()

check_url = Tachyon.server_url("check")
resp = Req.get!(check_url)

if resp.status != 200 do
  raise "Teiserver /hailstorm/check failed with status #{resp.status}: #{inspect(resp.body)}"
end

summary_handle = MetricsSummary.start("ci-benchmark")

{:ok, _pid} = Scenario.start_scenario(GenericLobbyScenario)
Process.sleep(soak_ms)

summary = MetricsSummary.stop(summary_handle)
Scenario.stop_scenario(GenericLobbyScenario.scenario().name)

report = MetricsSummary.format_markdown(summary)
IO.puts(report)

case System.get_env("GITHUB_STEP_SUMMARY") do
  nil ->
    :ok

  "" ->
    :ok

  path ->
    File.write!(path, report <> "\n", [:append])
end

if summary.requests_completed == 0 do
  raise "Benchmark completed 0 requests"
end
