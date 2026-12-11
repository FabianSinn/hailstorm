defmodule Hailstorm.Workers.LobbyBrowserWorker do
  @moduledoc """
  Connects to Teiserver, subscribes to the lobby list, and stays subscribed to
  measure lobby-list fan-out throughput and `lobby/subscribeList` latency under load.
  """

  use Hailstorm.Worker

  def name, do: "Lobby browser"

  def handle_frame({:text, msg}, state) do
    parsed = Jason.decode!(msg)
    state = track_frame(state, parsed)

    case parsed do
      %{"commandId" => "user/self", "type" => "event"} ->
        send(self(), :subscribe_list)
        {:ok, state}

      %{"commandId" => "lobby/subscribeList", "type" => "response", "status" => "success"} ->
        if not state.subscribed? do
          cast_scenario(state, %{event: :browser_subscribed})
        end

        schedule_resubscribe(state.resubscribe_interval_ms)
        {:ok, %{state | subscribed?: true, status_label: "Browsing"}}

      %{"commandId" => "lobby/unsubscribeList", "type" => "response", "status" => "success"} ->
        send(self(), :subscribe_list)
        {:ok, state}

      %{"commandId" => cmd_id, "type" => "event"}
      when cmd_id in ["lobby/listReset", "lobby/listUpdated"] ->
        {:ok, state}

      %{"type" => "event"} ->
        {:ok, state}

      %{"type" => "response", "status" => "success"} ->
        {:ok, state}

      _other ->
        Logger.warning("LobbyBrowserWorker ignored message: #{inspect(parsed)}")
        {:ok, state}
    end
  end

  def handle_info(:subscribe_list, state) do
    {msg, state} = send_request(state, "lobby/subscribeList")
    {:reply, {:text, msg}, state}
  end

  def handle_info(:resubscribe, state) do
    {msg, state} = send_request(state, "lobby/unsubscribeList")
    {:reply, {:text, msg}, state}
  end

  def init_state(args) do
    %{
      subscribed?: false,
      resubscribe_interval_ms: Keyword.get(args, :resubscribe_interval_ms, 0),
      status_label: "connecting"
    }
  end

  defp schedule_resubscribe(interval_ms) when interval_ms > 0 do
    jitter = interval_ms |> div(2) |> max(1) |> :rand.uniform()
    Process.send_after(self(), :resubscribe, interval_ms + jitter)
  end

  defp schedule_resubscribe(_interval_ms), do: :ok
end
