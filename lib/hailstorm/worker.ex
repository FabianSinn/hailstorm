defmodule Hailstorm.Worker do
  @moduledoc """
  Workers are used to connect to Teiserver and perform operations.
  """

  alias Ecto.UUID
  alias Hailstorm.Scenario.System

  @callback name :: String

  @enforce_keys [:name]
  defstruct [
    :name
  ]

  defmacro __using__(_opts) do
    quote location: :keep do
      alias Hailstorm.DataSource
      alias Hailstorm.Tachyon
      alias Hailstorm.Worker

      import Hailstorm.Worker,
        only: [
          log: 2,
          cast_scenario: 2,
          send_after_jitter: 1,
          send_request: 2,
          send_request: 3,
          track_frame: 2
        ]

      use WebSockex

      require Logger

      @doc false
      def start_link(arg) do
        %{user_id: user_id, token: token} =
          Keyword.get_lazy(arg, :user, fn -> Tachyon.get_user() end)

        conn_opts = [
          extra_headers: [
            {"authorization", "Bearer #{token}"},
            {"sec-websocket-protocol", "v0.tachyon"}
          ],
          socket_connect_timeout: 10_000,
          handle_initial_conn_failure: true,
          async: true
        ]

        state =
          arg
          |> Map.new()
          |> Map.delete(:user)
          |> Map.merge(%{
            user_id: user_id,
            status: :connecting,
            type: name(),
            status_label: nil,
            retry_conn_count: 0,
            connect_started_at: :erlang.monotonic_time(:millisecond),
            user_self_received?: false,
            pending_requests: %{}
          })
          |> Map.merge(init_state(arg))

        cfg = Application.get_env(:hailstorm, :tachyon)
        scheme = if cfg[:use_tls?], do: "wss://", else: "ws://"
        port = state[:tachyon_port] || cfg[:port]
        url = "#{scheme}#{cfg[:host]}:#{port}/tachyon"

        WebSockex.start_link(url, __MODULE__, state, conn_opts)
      end

      def handle_connect(_conn, state) do
        Logger.metadata(user_id: state.user_id, label: state.scenario_name)
        Logger.info("connected")
        Hailstorm.Scenario.System.register_worker(state.scenario_name, state.user_id)
        :telemetry.execute([:hailstorm, :worker_count], %{count: 1})

        duration_ms = :erlang.monotonic_time(:millisecond) - state.connect_started_at

        :telemetry.execute([:hailstorm, :ws_connect], %{duration_ms: duration_ms}, %{
          scenario: state.scenario_name
        })

        %{state | status: :running}
        |> handle_connected()
      end

      def handle_disconnect(connection_status_map, state) do
        cond do
          state.status == :closing ->
            {:ok, state}

          state.status == :connecting && Map.get(connection_status_map.reason, :code) == 401 &&
              state.retry_conn_count == 0 ->
            # Need to retrieve the user information and retry the connection
            raise "not implemented"

          true ->
            Logger.warning(
              "disconnecting because #{inspect(connection_status_map.reason)} #{inspect(state)}"
            )

            :telemetry.execute([:hailstorm, :worker_error], %{count: 1}, %{
              scenario: state.scenario_name
            })

            {:ok, state}
        end
      end

      def handle_ping(_ping_frame, state), do: {:reply, :pong, state}
      def handle_pong(_ping_frame, state), do: {:ok, state}

      def handle_cast(:shutdown, state) do
        msg = Worker.request("system/disconnect") |> Jason.encode!()
        WebSockex.cast(self(), :do_shutdown)
        {:reply, {:text, msg}, state}
      end

      def handle_cast(:do_shutdown, state) do
        Logger.info("shutting down")
        {:close, %{state | status: :closing}}
      end

      def terminate(reason, _state) do
        Logger.info("terminating connection because #{inspect(reason)}")

        case reason do
          {:local, _any} -> nil
          {:remote, 1000, _any} -> nil
          {:remote, :closed} -> nil
          :shutdown -> nil
          _any -> Logger.error("ws abnormal termination: #{inspect(reason)}")
        end

        :telemetry.execute([:hailstorm, :worker_count], %{count: -1})
      end

      def init_state(_arg), do: %{}

      def handle_frame(_any, state), do: {:ok, state}

      def handle_connected(state), do: {:ok, state}

      defoverridable init_state: 1, handle_frame: 2, handle_connected: 1
    end
  end

  def shutdown(pid), do: WebSockex.cast(pid, :shutdown)

  def request(cmd_id),
    do: %{commandId: cmd_id, messageId: to_string(UUID.generate(version: 7)), type: "request"}

  def request(cmd_id, data) do
    cmd_id
    |> request()
    |> Map.put(:data, data)
  end

  @doc """
  Builds and JSON-encodes a Tachyon request, recording its start time in
  `state.pending_requests` and emitting a `[:hailstorm, :request_sent]` telemetry event.
  """
  def send_request(state, cmd_id) do
    req = request(cmd_id)
    record_outbound_request(state, req)
  end

  def send_request(state, cmd_id, data) do
    req = request(cmd_id, data)
    record_outbound_request(state, req)
  end

  defp record_outbound_request(state, %{commandId: cmd_id, messageId: msg_id} = req) do
    now_ms = :erlang.monotonic_time(:millisecond)
    scenario = Map.get(state, :scenario_name, "unknown")
    pending = Map.get(state, :pending_requests, %{})

    :telemetry.execute([:hailstorm, :request_sent], %{count: 1}, %{
      scenario: scenario,
      command_id: cmd_id
    })

    next_state = Map.put(state, :pending_requests, Map.put(pending, msg_id, {cmd_id, now_ms}))
    {Jason.encode!(req), next_state}
  end

  @doc """
  Emits latency, error, connect-ready, and event telemetry for a decoded Tachyon frame
  and returns the updated worker state.
  """
  def track_frame(state, %{"type" => "response"} = parsed) do
    now_ms = :erlang.monotonic_time(:millisecond)
    scenario = Map.get(state, :scenario_name, "unknown")
    msg_id = parsed["messageId"]
    status = parsed["status"] || "unknown"
    pending = Map.get(state, :pending_requests, %{})

    {entry, next_pending} = Map.pop(pending, msg_id)

    {cmd_id, duration_ms} =
      case entry do
        {recorded_cmd, start_ms} -> {recorded_cmd, max(now_ms - start_ms, 0)}
        nil -> {parsed["commandId"] || "unknown", nil}
      end

    if is_integer(duration_ms) do
      :telemetry.execute([:hailstorm, :request_complete], %{duration_ms: duration_ms}, %{
        scenario: scenario,
        command_id: cmd_id,
        status: status
      })
    end

    if status != "success" do
      :telemetry.execute([:hailstorm, :response_error], %{count: 1}, %{
        scenario: scenario,
        command_id: cmd_id,
        reason: parsed["reason"] || "unknown"
      })
    end

    Map.put(state, :pending_requests, next_pending)
  end

  def track_frame(state, %{"type" => "event", "commandId" => cmd_id}) do
    scenario = Map.get(state, :scenario_name, "unknown")

    :telemetry.execute([:hailstorm, :event_received], %{count: 1}, %{
      scenario: scenario,
      command_id: cmd_id
    })

    if cmd_id == "user/self" and not Map.get(state, :user_self_received?, false) do
      started_at = Map.get(state, :connect_started_at)

      if is_integer(started_at) do
        duration_ms = max(:erlang.monotonic_time(:millisecond) - started_at, 0)

        :telemetry.execute([:hailstorm, :connect_ready], %{duration_ms: duration_ms}, %{
          scenario: scenario
        })
      end

      Map.put(state, :user_self_received?, true)
    else
      state
    end
  end

  def track_frame(state, _parsed), do: state

  def start_worker(scenario_name, worker_module, opts \\ []) do
    spec = %{
      id: worker_module,
      start: {worker_module, :start_link, [[scenario_name: scenario_name] ++ opts]},
      type: :worker,
      restart: :temporary
    }

    scenario_name
    |> System.via_worker_sup_name()
    |> DynamicSupervisor.start_child(spec)
  end

  def log(%{scenario_name: scenario_name, user_id: user_id} = state, message) do
    scenario_name
    |> System.via_scenario_name()
    |> GenServer.cast({:log, %{message: message, user_id: user_id}})

    state
  end

  def cast_scenario(%{scenario_name: scenario_name, user_id: user_id} = state, message) do
    scenario_name
    |> System.via_scenario_name()
    |> GenServer.cast({:worker_message, user_id, message})

    state
  end

  def send_after_jitter(msg, base \\ 1000, max_jitter \\ 4000) do
    Process.send_after(self(), msg, base + :rand.uniform(max_jitter))
  end
end
