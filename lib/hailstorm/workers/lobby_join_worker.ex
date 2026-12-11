defmodule Hailstorm.Workers.LobbyJoinWorker do
  @moduledoc """
  Connects to the server, joins a lobby, and toggles between queue and spectating.
  """
  alias Hailstorm.Tachyon.LobbyMemberCommands

  use Hailstorm.Worker

  def name, do: "Lobby join"

  def handle_frame({:text, msg}, %{user_id: user_id} = state) do
    parsed = Jason.decode!(msg)
    state = track_frame(state, parsed)

    case parsed do
      %{"commandId" => "lobby/join", "type" => "response", "status" => "success", "data" => data} ->
        if get_in(data, ["spectators", to_string(user_id)]) != nil do
          # TODO: if data["id"] != state.lobby_id, raise an error in some way
          {msg, state} = send_request(state, "lobby/joinQueue")

          state =
            %{state | lobby_state: :spectating, status_label: "Spectating"}
            |> Worker.log("Joined lobby #{state.lobby_id}")
            |> Worker.cast_scenario(%{event: :lobby_joined, lobby_id: state.lobby_id})

          {:reply, {:text, msg}, state}
        else
          {:ok, state}
        end

      %{"commandId" => "lobby/updated", "type" => "event", "data" => data} ->
        p_id = to_string(state.user_id)

        cond do
          get_in(data, ["players", p_id]) != nil ->
            send_after_jitter(:spectate)

            state = %{state | lobby_state: :playing, status_label: "Player"}
            {:ok, state}

          get_in(data, ["spectators", p_id]) != nil ->
            send_after_jitter(:join_queue)

            state = %{state | lobby_state: :spectating, status_label: "Spectator"}
            {:ok, state}

          true ->
            {:ok, state}
        end

      %{"commandId" => "user/self"} ->
        send(self(), :subscribe_list)

        case parsed["data"]["user"]["currentLobby"] do
          nil ->
            send(self(), :join_lobby)
            {:ok, state}

          _lobby_id ->
            send(self(), :leave_lobby)
            {:ok, state}
        end

      %{"commandId" => cmd_id, "type" => "event"}
      when cmd_id in ["lobby/listUpdated", "lobby/listReset"] ->
        {:ok, state}

      %{"commandId" => _cmd_id, "type" => "response", "status" => "success"} ->
        {:ok, state}

      _any ->
        Logger.warning("ignored message: #{inspect(parsed)}")
        {:ok, state}
    end
  end

  def handle_info(:join_lobby, %{lobby_id: lobby_id} = state) do
    data = LobbyMemberCommands.join_lobby(lobby_id)
    {msg, state} = send_request(state, "lobby/join", data)
    {:reply, {:text, msg}, state}
  end

  def handle_info(:subscribe_list, state) do
    {msg, state} = send_request(state, "lobby/subscribeList")
    {:reply, {:text, msg}, state}
  end

  def handle_info(:spectate, state) do
    {msg, state} = send_request(state, "lobby/spectate")
    {:reply, {:text, msg}, state}
  end

  def handle_info(:join_queue, state) do
    {msg, state} = send_request(state, "lobby/joinQueue")
    {:reply, {:text, msg}, state}
  end

  def handle_info(:leave_lobby, state) do
    {msg, state} = send_request(state, "lobby/leave")
    send_after_jitter(:join_lobby)
    {:reply, {:text, msg}, state}
  end

  def handle_connected(state) do
    {:ok, state}
  end

  def init_state(args) do
    %{
      lobby_id: args[:lobby_id],
      lobby_state: :no_lobby,
      status_label: "Connecting"
    }
  end
end
