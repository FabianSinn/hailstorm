defmodule Hailstorm.Workers.LobbyChurnWorker do
  @moduledoc """
  Creates a Tachyon lobby and periodically updates its map name to generate
  steady lobby-list update traffic.
  """
  alias Hailstorm.Tachyon.LobbyHostCommands

  use Hailstorm.Worker

  def name, do: "Lobby churn"

  def handle_frame({:text, msg}, state) do
    parsed = Jason.decode!(msg)
    state = track_frame(state, parsed)

    case parsed do
      %{"commandId" => "user/self", "type" => "event"} ->
        case parsed["data"]["user"]["currentLobby"] do
          nil ->
            send(self(), :create_lobby)
            {:ok, state}

          lobby_id ->
            schedule_next_churn(state.churn_interval_ms)
            {:ok, %{state | lobby_id: lobby_id, status_label: "Churning (#{lobby_id})"}}
        end

      %{"commandId" => "lobby/create", "type" => "response", "status" => "success"} ->
        lobby_id = parsed["data"]["id"]
        cast_scenario(state, %{event: :lobby_created, lobby_id: lobby_id})
        initial_delay = state.churn_interval_ms |> max(1) |> :rand.uniform()
        Process.send_after(self(), :churn, initial_delay)
        {:ok, %{state | lobby_id: lobby_id, status_label: "Churning (#{lobby_id})"}}

      %{"commandId" => "lobby/update", "type" => "response"} ->
        schedule_next_churn(state.churn_interval_ms)
        {:ok, state}

      %{"type" => "event"} ->
        {:ok, state}

      %{"type" => "response", "status" => "success"} ->
        {:ok, state}

      _other ->
        Logger.warning("LobbyChurnWorker ignored message: #{inspect(parsed)}")
        {:ok, state}
    end
  end

  def handle_info(:create_lobby, state) do
    data = LobbyHostCommands.create_lobby(state.user_id)
    {msg, state} = send_request(state, "lobby/create", data)
    {:reply, {:text, msg}, state}
  end

  def handle_info(:churn, state) do
    tick = state.churn_tick + 1
    {msg, state} = send_request(state, "lobby/update", %{mapName: "Bench Map #{tick}"})
    {:reply, {:text, msg}, %{state | churn_tick: tick}}
  end

  def init_state(args) do
    %{
      lobby_id: nil,
      churn_interval_ms: Keyword.get(args, :churn_interval_ms, 500),
      churn_tick: 0,
      status_label: "connecting"
    }
  end

  defp schedule_next_churn(interval_ms) when interval_ms > 0 do
    Process.send_after(self(), :churn, interval_ms)
  end

  defp schedule_next_churn(_interval_ms), do: :ok
end
