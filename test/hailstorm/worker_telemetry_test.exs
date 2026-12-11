defmodule Hailstorm.WorkerTelemetryTest do
  alias Hailstorm.Worker

  use ExUnit.Case, async: false

  setup do
    test_pid = self()
    handler_id = "worker-telemetry-test-#{:erlang.unique_integer([:positive])}"

    events = [
      [:hailstorm, :request_sent],
      [:hailstorm, :request_complete],
      [:hailstorm, :response_error],
      [:hailstorm, :event_received],
      [:hailstorm, :connect_ready]
    ]

    :ok =
      :telemetry.attach_many(
        handler_id,
        events,
        fn event, measurements, metadata, _config ->
          send(test_pid, {:telemetry_event, event, measurements, metadata})
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    state = %{
      scenario_name: "bench-test",
      connect_started_at: :erlang.monotonic_time(:millisecond) - 25,
      user_self_received?: false,
      pending_requests: %{}
    }

    {:ok, state: state}
  end

  test "send_request/2 and track_frame/2 measure request RTT on success response", %{state: state} do
    {json, state} = Worker.send_request(state, "lobby/subscribeList")
    decoded = Jason.decode!(json)
    msg_id = decoded["messageId"]

    assert_receive {:telemetry_event, [:hailstorm, :request_sent], %{count: 1},
                    %{scenario: "bench-test", command_id: "lobby/subscribeList"}}

    response = %{
      "type" => "response",
      "commandId" => "lobby/subscribeList",
      "messageId" => msg_id,
      "status" => "success"
    }

    next_state = Worker.track_frame(state, response)
    assert next_state.pending_requests == %{}

    assert_receive {:telemetry_event, [:hailstorm, :request_complete], %{duration_ms: rtt_ms},
                    %{
                      scenario: "bench-test",
                      command_id: "lobby/subscribeList",
                      status: "success"
                    }}

    assert rtt_ms >= 0
  end

  test "track_frame/2 emits response_error on failed responses", %{state: state} do
    {json, state} = Worker.send_request(state, "lobby/join", %{id: "missing"})
    msg_id = Jason.decode!(json)["messageId"]

    response = %{
      "type" => "response",
      "commandId" => "lobby/join",
      "messageId" => msg_id,
      "status" => "failed",
      "reason" => "invalid_request"
    }

    _next_state = Worker.track_frame(state, response)

    assert_receive {:telemetry_event, [:hailstorm, :request_complete], %{duration_ms: _ms},
                    %{scenario: "bench-test", command_id: "lobby/join", status: "failed"}}

    assert_receive {:telemetry_event, [:hailstorm, :response_error], %{count: 1},
                    %{
                      scenario: "bench-test",
                      command_id: "lobby/join",
                      reason: "invalid_request"
                    }}
  end

  test "track_frame/2 emits event_received and connect_ready once on user/self", %{state: state} do
    ev = %{"type" => "event", "commandId" => "user/self", "data" => %{}}

    state = Worker.track_frame(state, ev)
    assert state.user_self_received? == true

    assert_receive {:telemetry_event, [:hailstorm, :event_received], %{count: 1},
                    %{scenario: "bench-test", command_id: "user/self"}}

    assert_receive {:telemetry_event, [:hailstorm, :connect_ready], %{duration_ms: duration_ms},
                    %{scenario: "bench-test"}}

    assert duration_ms >= 25

    _state = Worker.track_frame(state, ev)
    refute_receive {:telemetry_event, [:hailstorm, :connect_ready], _m, _meta}
  end
end
