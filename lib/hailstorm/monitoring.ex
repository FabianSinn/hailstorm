defmodule Hailstorm.Monitoring do
  @moduledoc false

  alias Hailstorm.Scenario

  use PromEx.Plugin

  @worker_count_metrics_event_name [:prom_ex, :plugin, :hailstorm, :worker]
  @latency_buckets [5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000]
  @connect_buckets [10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000]

  @impl PromEx.Plugin
  def event_metrics(_opts) do
    Event.build(
      :hailstorm_even_metrics,
      [
        counter(
          [:hailstorm, :worker_error],
          event_name: [:hailstorm, :worker_error],
          measurement: fn _m -> 1 end,
          tags: [:scenario]
        ),
        counter(
          [:hailstorm, :request, :sent, :total],
          event_name: [:hailstorm, :request_sent],
          measurement: :count,
          tags: [:scenario, :command_id]
        ),
        counter(
          [:hailstorm, :response, :error, :total],
          event_name: [:hailstorm, :response_error],
          measurement: :count,
          tags: [:scenario, :command_id, :reason]
        ),
        counter(
          [:hailstorm, :event, :received, :total],
          event_name: [:hailstorm, :event_received],
          measurement: :count,
          tags: [:scenario, :command_id]
        ),
        distribution(
          [:hailstorm, :request, :duration, :milliseconds],
          event_name: [:hailstorm, :request_complete],
          measurement: :duration_ms,
          tags: [:scenario, :command_id, :status],
          reporter_options: [buckets: @latency_buckets]
        ),
        distribution(
          [:hailstorm, :connect, :ready, :milliseconds],
          event_name: [:hailstorm, :connect_ready],
          measurement: :duration_ms,
          tags: [:scenario],
          reporter_options: [buckets: @connect_buckets]
        )
      ]
    )
  end

  @impl PromEx.Plugin
  def polling_metrics(opts) do
    poll_rate = Keyword.get(opts, :poll_rate, 1_000)

    [
      hailstorm_worker_metrics(poll_rate)
    ]
  end

  defp hailstorm_worker_metrics(poll_rate) do
    Polling.build(
      :hailstorm_polling_metrics,
      poll_rate,
      {__MODULE__, :execute_hailstorm_worker_metrics, []},
      [
        last_value(
          [:hailstorm, :worker],
          event_name: @worker_count_metrics_event_name,
          description: "how many workers across all scenarios",
          measurement: :count
        )
      ]
    )
  end

  @doc false
  def execute_hailstorm_worker_metrics do
    count = Scenario.count_workers()

    :telemetry.execute(@worker_count_metrics_event_name, %{count: count}, %{})
  end
end
