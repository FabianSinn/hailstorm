defmodule Hailstorm.Tachyon do
  @moduledoc """
  Functions related to Tachyon connections
  """

  def server_url(path, port \\ nil) do
    cfg = Application.get_env(:hailstorm, :tachyon, [])
    host = Keyword.get(cfg, :host, "localhost")
    resolved_port = port || Keyword.get(cfg, :port, 4000)
    scheme = if Keyword.get(cfg, :use_tls?, false), do: "https", else: "http"
    "#{scheme}://#{host}:#{resolved_port}/hailstorm/#{path}"
  end

  # Hailstorm.Tachyon.get_user()
  def get_user do
    url = server_url("create_user")
    resp = Req.post!(url)

    if resp.status != 201 do
      raise "Error with create_user: #{inspect(resp.body)}"
    end

    %{
      "user" => %{"id" => user_id},
      "token" => %{"value" => token}
    } = resp.body

    %{user_id: user_id, token: token}
  end

  @doc """
  Pre-provisions `count` users concurrently via `/hailstorm/create_user`.
  """
  def create_users(count, opts \\ [])

  def create_users(count, _opts) when count <= 0, do: []

  def create_users(count, opts) do
    max_concurrency = Keyword.get(opts, :max_concurrency, 16)
    timeout = Keyword.get(opts, :timeout, 30_000)

    1..count
    |> Task.async_stream(fn _idx -> get_user() end,
      max_concurrency: max_concurrency,
      timeout: timeout,
      ordered: false
    )
    |> Enum.map(fn {:ok, user} -> user end)
  end
end
