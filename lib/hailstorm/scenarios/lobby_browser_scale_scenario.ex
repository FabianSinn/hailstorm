defmodule Hailstorm.Scenarios.LobbyBrowserScaleScenario do
  @moduledoc """
  Benchmarks lobby-list fan-out and subscription latency by running `lobbies`
  churning lobbies alongside `browsers` clients subscribed to `lobby/subscribeList`.
  """
  alias Hailstorm.Scenario.StartTask
  alias Hailstorm.Tachyon
  alias Hailstorm.Workers.LobbyBrowserWorker
  alias Hailstorm.Workers.LobbyChurnWorker

  use Hailstorm.Scenario

  @impl Hailstorm.Scenario
  def scenario do
    %Scenario{
      name: "Lobby browser scale",
      module: __MODULE__
    }
  end

  def initial_state(state, _args) do
    lobbies = env_int("BENCH_LOBBIES", 50)
    browsers = env_int("BENCH_BROWSERS", 500)
    churn_interval_ms = env_int("BENCH_CHURN_INTERVAL_MS", 500)
    resubscribe_interval_ms = env_int("BENCH_RESUBSCRIBE_MS", 15_000)
    ramp_ms = env_int("BENCH_RAMP_MS", 10_000)

    send(self(), :provision_and_start)

    Map.merge(state, %{
      accept_logs: false,
      lobbies_target: lobbies,
      browsers_target: browsers,
      churn_interval_ms: churn_interval_ms,
      resubscribe_interval_ms: resubscribe_interval_ms,
      ramp_ms: ramp_ms,
      lobbies_created: 0,
      browsers_subscribed: 0,
      browsers_started?: false,
      browser_users: []
    })
  end

  @impl GenServer
  def handle_info(:provision_and_start, state) do
    scenario_pid = self()
    total_users = state.lobbies_target + state.browsers_target

    {:ok, _pid} =
      Task.Supervisor.start_child(Hailstorm.TaskSupervisor, fn ->
        users = Tachyon.create_users(total_users, max_concurrency: 16, timeout: 120_000)
        send(scenario_pid, {:users_provisioned, users})
      end)

    {:noreply, state}
  end

  def handle_info({:users_provisioned, users}, state) do
    {lobby_users, browser_users} = Enum.split(users, state.lobbies_target)
    lobby_tuple = List.to_tuple(lobby_users)

    {:ok, _pid} =
      StartTask.start_ramp(
        scenario().name,
        LobbyChurnWorker,
        state.lobbies_target,
        duration_ms: min(state.ramp_ms, 2_000),
        step_ms: 100,
        worker_opts: fn idx ->
          [
            user: elem(lobby_tuple, idx),
            churn_interval_ms: state.churn_interval_ms
          ]
        end
      )

    # Fallback timer in case some lobbies are slow to create
    Process.send_after(self(), :start_browsers, 5_000)

    {:noreply, %{state | browser_users: browser_users}}
  end

  def handle_info(:start_browsers, %{browsers_started?: true} = state) do
    {:noreply, state}
  end

  def handle_info(:start_browsers, state) do
    browser_tuple = List.to_tuple(state.browser_users)

    {:ok, _pid} =
      StartTask.start_ramp(
        scenario().name,
        LobbyBrowserWorker,
        length(state.browser_users),
        duration_ms: state.ramp_ms,
        step_ms: 100,
        worker_opts: fn idx ->
          [
            user: elem(browser_tuple, idx),
            resubscribe_interval_ms: state.resubscribe_interval_ms
          ]
        end
      )

    {:noreply, %{state | browsers_started?: true, browser_users: []}}
  end

  def handle_worker_message(%{event: :lobby_created}, _user_id, state) do
    created = state.lobbies_created + 1
    state = %{state | lobbies_created: created}

    if created >= state.lobbies_target and not state.browsers_started? do
      send(self(), :start_browsers)
    end

    {:noreply, state}
  end

  def handle_worker_message(%{event: :browser_subscribed}, _user_id, state) do
    {:noreply, %{state | browsers_subscribed: state.browsers_subscribed + 1}}
  end

  def handle_worker_message(_message, _user_id, state), do: {:noreply, state}

  def handle_call(:stats, _from, state) do
    stats = %{
      lobbies_created: state.lobbies_created,
      lobbies_target: state.lobbies_target,
      browsers_subscribed: state.browsers_subscribed,
      browsers_target: state.browsers_target
    }

    {:reply, stats, state}
  end

  defp env_int(key, default) do
    case System.get_env(key) do
      nil -> default
      "" -> default
      raw -> String.to_integer(raw)
    end
  end
end
