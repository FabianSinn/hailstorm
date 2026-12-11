defmodule Hailstorm.MetricsSummary do
  @moduledoc """
  Lightweight ETS-backed telemetry collector for summarizing benchmark runs
  (p50/p95/p99 latency, throughput, and error counts) in CLI and CI runs.
  """

  @events [
    [:hailstorm, :ws_connect],
    [:hailstorm, :connect_ready],
    [:hailstorm, :request_sent],
    [:hailstorm, :request_complete],
    [:hailstorm, :response_error],
    [:hailstorm, :event_received],
    [:hailstorm, :worker_error]
  ]

  defstruct [:handler_id, :counters, :latencies, :started_at_ms]

  @doc """
  Starts collecting Hailstorm telemetry into ETS tables and returns a handle.
  """
  def start(name \\ nil) do
    handler_id = name || "hailstorm-metrics-summary-#{:erlang.unique_integer([:positive])}"
    counters = :ets.new(:hailstorm_summary_counters, [:set, :public, {:write_concurrency, true}])

    latencies =
      :ets.new(:hailstorm_summary_latencies, [:bag, :public, {:write_concurrency, true}])

    handle = %__MODULE__{
      handler_id: handler_id,
      counters: counters,
      latencies: latencies,
      started_at_ms: :erlang.monotonic_time(:millisecond)
    }

    :ok = :telemetry.attach_many(handler_id, @events, &__MODULE__.handle_event/4, handle)
    handle
  end

  @doc """
  Detaches the telemetry handler and frees the ETS tables, returning the final snapshot.
  """
  def stop(%__MODULE__{} = handle) do
    result = snapshot(handle)
    :telemetry.detach(handle.handler_id)
    :ets.delete(handle.counters)
    :ets.delete(handle.latencies)
    result
  end

  @doc """
  Computes a summary map from the currently recorded metrics without stopping collection.
  """
  def snapshot(%__MODULE__{} = handle) do
    elapsed_ms = max(:erlang.monotonic_time(:millisecond) - handle.started_at_ms, 1)
    elapsed_s = elapsed_ms / 1_000.0

    counter_entries = :ets.tab2list(handle.counters)
    latency_entries = :ets.tab2list(handle.latencies)

    requests_by_cmd =
      latency_entries
      |> Enum.filter(fn {{kind, _cmd}, _sample} -> kind == :request end)
      |> Enum.group_by(fn {{:request, cmd}, _sample} -> cmd end, fn {_key, {_seq, ms}} -> ms end)
      |> Map.new(fn {cmd, values} ->
        {cmd, summarize_latencies(values, elapsed_s)}
      end)

    connect_ready_vals =
      for {{:connect_ready, :all}, {_seq, ms}} <- latency_entries, do: ms

    ws_connect_vals =
      for {{:ws_connect, :all}, {_seq, ms}} <- latency_entries, do: ms

    events_by_cmd =
      counter_entries
      |> Enum.filter(fn {key, _count} -> match?({:event_received, _cmd}, key) end)
      |> Map.new(fn {{:event_received, cmd}, count} -> {cmd, count} end)

    response_errors =
      counter_entries
      |> Enum.filter(fn {key, _count} -> match?({:response_error, _cmd, _reason}, key) end)
      |> Map.new(fn {{:response_error, cmd, reason}, count} -> {{cmd, reason}, count} end)

    %{
      elapsed_s: Float.round(elapsed_s, 2),
      requests_sent: counter_value(handle.counters, :requests_sent),
      requests_completed: counter_value(handle.counters, :requests_completed),
      worker_errors: counter_value(handle.counters, :worker_errors),
      response_error_count: response_errors |> Map.values() |> Enum.sum(),
      response_errors: response_errors,
      events_received: events_by_cmd |> Map.values() |> Enum.sum(),
      events_by_cmd: events_by_cmd,
      ws_connect: summarize_latencies(ws_connect_vals, elapsed_s),
      connect_ready: summarize_latencies(connect_ready_vals, elapsed_s),
      requests_by_cmd: requests_by_cmd
    }
  end

  @doc """
  Formats a `snapshot/1` result as a Markdown report suitable for CI summaries.
  """
  def format_markdown(summary) do
    req_rate = Float.round(summary.requests_completed / max(summary.elapsed_s, 0.001), 1)
    ev_rate = Float.round(summary.events_received / max(summary.elapsed_s, 0.001), 1)

    req_line =
      "#{summary.requests_completed} completed / #{summary.requests_sent} sent (#{req_rate} req/s)"

    err_line =
      "#{summary.worker_errors} worker errors, #{summary.response_error_count} failed responses"

    header = """
    ### Hailstorm Benchmark Summary

    - **Duration:** #{summary.elapsed_s}s
    - **Requests:** #{req_line}
    - **Events received:** #{summary.events_received} (#{ev_rate} events/s)
    - **Errors:** #{err_line}
    - **WS connect:** #{format_latency_inline(summary.ws_connect)}
    - **Connect -> `user/self`:** #{format_latency_inline(summary.connect_ready)}
    """

    req_rows =
      summary.requests_by_cmd
      |> Enum.sort_by(fn {cmd, _stats} -> cmd end)
      |> Enum.map_join("\n", &format_request_row/1)

    req_table =
      if req_rows == "" do
        "\n_No completed requests recorded._\n"
      else
        """

        #### Request Latency by Command

        | Command | Count | Req/s | p50 | p95 | p99 | Max |
        |---|---:|---:|---:|---:|---:|---:|
        #{req_rows}
        """
      end

    header <> req_table
  end

  defp format_request_row({cmd, stats}) do
    cols = [
      "`#{cmd}`",
      stats.count,
      stats.rate_per_s,
      "#{stats.p50} ms",
      "#{stats.p95} ms",
      "#{stats.p99} ms",
      "#{stats.max} ms"
    ]

    "| " <> Enum.join(cols, " | ") <> " |"
  end

  defp format_latency_inline(%{count: 0}), do: "n/a"

  defp format_latency_inline(stats) do
    parts = [
      "n=#{stats.count}",
      "p50=#{stats.p50} ms",
      "p95=#{stats.p95} ms",
      "p99=#{stats.p99} ms",
      "max=#{stats.max} ms"
    ]

    Enum.join(parts, ", ")
  end

  @doc false
  def handle_event([:hailstorm, :ws_connect], %{duration_ms: ms}, _meta, handle) do
    seq = :erlang.unique_integer([:monotonic])
    :ets.insert(handle.latencies, {{:ws_connect, :all}, {seq, ms}})
  end

  def handle_event([:hailstorm, :connect_ready], %{duration_ms: ms}, _meta, handle) do
    seq = :erlang.unique_integer([:monotonic])
    :ets.insert(handle.latencies, {{:connect_ready, :all}, {seq, ms}})
  end

  def handle_event([:hailstorm, :request_sent], %{count: count}, _meta, handle) do
    :ets.update_counter(handle.counters, :requests_sent, {2, count}, {:requests_sent, 0})
  end

  def handle_event(
        [:hailstorm, :request_complete],
        %{duration_ms: ms},
        %{command_id: cmd_id},
        handle
      ) do
    seq = :erlang.unique_integer([:monotonic])
    :ets.insert(handle.latencies, {{:request, cmd_id}, {seq, ms}})
    :ets.update_counter(handle.counters, :requests_completed, {2, 1}, {:requests_completed, 0})
  end

  def handle_event(
        [:hailstorm, :response_error],
        %{count: count},
        %{command_id: cmd_id, reason: reason},
        handle
      ) do
    key = {:response_error, cmd_id, reason}
    :ets.update_counter(handle.counters, key, {2, count}, {key, 0})
  end

  def handle_event(
        [:hailstorm, :event_received],
        %{count: count},
        %{command_id: cmd_id},
        handle
      ) do
    key = {:event_received, cmd_id}
    :ets.update_counter(handle.counters, key, {2, count}, {key, 0})
  end

  def handle_event([:hailstorm, :worker_error], %{count: count}, _meta, handle) do
    :ets.update_counter(handle.counters, :worker_errors, {2, count}, {:worker_errors, 0})
  end

  defp counter_value(table, key) do
    case :ets.lookup(table, key) do
      [{^key, val}] -> val
      [] -> 0
    end
  end

  defp summarize_latencies([], _elapsed_s) do
    %{count: 0, rate_per_s: 0.0, p50: 0, p95: 0, p99: 0, max: 0}
  end

  defp summarize_latencies(values, elapsed_s) do
    sorted = Enum.sort(values)
    count = length(sorted)

    %{
      count: count,
      rate_per_s: Float.round(count / max(elapsed_s, 0.001), 1),
      p50: percentile(sorted, count, 0.50),
      p95: percentile(sorted, count, 0.95),
      p99: percentile(sorted, count, 0.99),
      max: List.last(sorted)
    }
  end

  defp percentile(sorted, count, p) do
    idx = max(ceil(count * p) - 1, 0) |> min(count - 1)
    Enum.at(sorted, idx)
  end
end
