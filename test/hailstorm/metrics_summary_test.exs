defmodule Hailstorm.MetricsSummaryTest do
  alias Hailstorm.MetricsSummary

  use ExUnit.Case, async: false

  test "aggregates latency percentiles, counts, and markdown output" do
    handle = MetricsSummary.start()

    :telemetry.execute([:hailstorm, :ws_connect], %{duration_ms: 12}, %{scenario: "s"})
    :telemetry.execute([:hailstorm, :connect_ready], %{duration_ms: 45}, %{scenario: "s"})

    for ms <- [10, 20, 30, 40, 50, 60, 70, 80, 90, 100] do
      :telemetry.execute([:hailstorm, :request_sent], %{count: 1}, %{
        scenario: "s",
        command_id: "lobby/join"
      })

      :telemetry.execute([:hailstorm, :request_complete], %{duration_ms: ms}, %{
        scenario: "s",
        command_id: "lobby/join",
        status: "success"
      })
    end

    :telemetry.execute([:hailstorm, :response_error], %{count: 1}, %{
      scenario: "s",
      command_id: "lobby/join",
      reason: "invalid_request"
    })

    :telemetry.execute([:hailstorm, :event_received], %{count: 1}, %{
      scenario: "s",
      command_id: "lobby/listUpdated"
    })

    summary = MetricsSummary.stop(handle)

    assert summary.requests_sent == 10
    assert summary.requests_completed == 10
    assert summary.response_error_count == 1
    assert summary.events_received == 1
    assert summary.ws_connect.p50 == 12
    assert summary.connect_ready.p50 == 45

    join_stats = summary.requests_by_cmd["lobby/join"]
    assert join_stats.count == 10
    assert join_stats.p50 == 50
    assert join_stats.p95 == 100
    assert join_stats.p99 == 100
    assert join_stats.max == 100

    md = MetricsSummary.format_markdown(summary)
    assert md =~ "Hailstorm Benchmark Summary"
    assert md =~ "`lobby/join`"
  end
end
