defmodule Hailstorm.Workers.LobbyCreateWorker do
  @moduledoc """
  Connects to the server, creates a lobby, and stays connected.
  """
  alias Hailstorm.Tachyon.LobbyHostCommands

  use Hailstorm.Worker

  def name, do: "Lobby create"

  def handle_frame({:text, msg}, state) do
    parsed = Jason.decode!(msg)
    state = track_frame(state, parsed)

    case parsed do
      %{"commandId" => ev_id, "type" => "event"}
      when ev_id in ["lobby/updated", "lobby/listReset", "lobby/listUpdated"] ->
        {:ok, state}

      %{"commandId" => "user/self"} ->
        send(self(), :subscribe_list)

        case parsed["data"]["user"]["currentLobby"] do
          nil ->
            send(self(), :create_lobby)
            {:ok, state}

          lobby_id ->
            state = Map.put(state, :lobby_id, lobby_id)
            {:ok, state}
        end

      %{"commandId" => "lobby/create", "type" => "response", "status" => "success"} ->
        lobby_id = parsed["data"]["id"]

        state =
          state
          |> Map.put(:lobby_id, lobby_id)
          |> Worker.log("Created lobby #{lobby_id}")
          |> Worker.cast_scenario(%{event: :lobby_created, lobby_id: lobby_id})

        {:ok, %{state | status_label: "Hosting (#{lobby_id})"}}

      %{"commandId" => _cmd_id, "type" => "response", "status" => "success"} ->
        {:ok, state}

      _any ->
        Logger.warning("ignored message #{inspect(parsed)}")
        {:ok, state}
    end
  end

  def handle_info(:subscribe_list, state) do
    {msg, state} = send_request(state, "lobby/subscribeList")
    {:reply, {:text, msg}, state}
  end

  def handle_info(:create_lobby, state) do
    data = LobbyHostCommands.create_lobby(state.user_id)
    {msg, state} = send_request(state, "lobby/create", data)
    {:reply, {:text, msg}, state}
  end

  def handle_connected(state) do
    {:ok, state}
  end

  def init_state(_args) do
    %{
      lobby_id: nil,
      status_label: "connecting"
    }
  end
end
