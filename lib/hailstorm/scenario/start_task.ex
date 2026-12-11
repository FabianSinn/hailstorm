defmodule Hailstorm.Scenario.StartTask do
  @moduledoc false
  alias Hailstorm.Scenario
  alias Hailstorm.Worker

  use Task

  def start_worker_task(scenario) do
    {:ok, _pid} =
      Scenario.System.via_worker_sup_name(scenario.name)
      |> DynamicSupervisor.start_child({__MODULE__, scenario})
  end

  @doc """
  Starts an asynchronous supervised ramp task under `scenario_name` that spawns
  `count` workers of `worker_module` spread evenly over `duration_ms`.

  Options:
    * `:duration_ms` - total ramp duration in milliseconds (default `0`)
    * `:step_ms` - sleep granularity in milliseconds (default `100`)
    * `:worker_opts` - keyword list or `fn idx -> opts end` passed to `Worker.start_worker/3`
  """
  def start_ramp(scenario_name, worker_module, count, opts \\ []) do
    spec = %{
      id: {__MODULE__, :ramp, make_ref()},
      start:
        {Task, :start_link, [__MODULE__, :run_ramp, [scenario_name, worker_module, count, opts]]},
      restart: :temporary
    }

    scenario_name
    |> Scenario.System.via_worker_sup_name()
    |> DynamicSupervisor.start_child(spec)
  end

  def run_ramp(scenario_name, worker_module, count, opts \\ []) do
    Scenario.System.register_start_task(scenario_name)
    execute_ramp(scenario_name, worker_module, count, opts)
  end

  def execute_ramp(scenario_name, worker_module, count, opts \\ []) do
    duration_ms = Keyword.get(opts, :duration_ms, 0)
    step_ms = Keyword.get(opts, :step_ms, 100)
    worker_opts = Keyword.get(opts, :worker_opts, [])
    spawn_fn = Keyword.get(opts, :spawn_fn, &Worker.start_worker/3)
    sleep_fn = Keyword.get(opts, :sleep_fn, &:timer.sleep/1)

    plan = rampup(count, duration_ms, step_ms)

    _total =
      Enum.reduce(plan, 0, fn
        {:spawn, n}, offset ->
          Enum.each(offset..(offset + n - 1), fn idx ->
            per_worker_opts =
              if is_function(worker_opts, 1), do: worker_opts.(idx), else: worker_opts

            spawn_fn.(scenario_name, worker_module, per_worker_opts)
          end)

          offset + n

        {:sleep, ms}, offset ->
          sleep_fn.(ms)
          offset
      end)

    :ok
  end

  def start_link(scenario) do
    Task.start_link(__MODULE__, :start_workers, [scenario])
  end

  def start_workers(scenario) do
    Scenario.System.register_start_task(scenario.name)
    add_workers(scenario)
  end

  def add_workers(scenario) do
    plan = rampup(scenario.vus, scenario.rampup_duration, scenario.rampup_step)
    execute_plan(plan, scenario)
    :ok
  end

  defp execute_plan([], _scenario), do: :ok

  defp execute_plan([{:spawn, n} | rest], scenario) do
    Enum.each(1..n, fn _idx ->
      spec =
        scenario.worker.child_spec(Map.merge(%{scenario: scenario}, scenario.worker_args))
        # don't restart workers (for now)
        |> Map.put(:restart, :temporary)

      {:ok, _pid} =
        DynamicSupervisor.start_child(Scenario.System.via_worker_sup_name(scenario.name), spec)
    end)

    execute_plan(rest, scenario)
  end

  defp execute_plan([{:sleep, t} | rest], scenario) do
    :timer.sleep(t)
    execute_plan(rest, scenario)
  end

  @doc """
  returns a list of action so that over `total_duration`, `total_actions` are
  evenly spread, while sleeping by durations multiple of `sleep_step`
  """
  @spec rampup(total_actions :: integer(), total_duration :: number(), sleep_step :: integer()) ::
          [
            {:spawn, non_neg_integer()} | {:sleep, integer()}
          ]
  def rampup(n, t, step \\ 1)

  def rampup(n, _t, _step) when n <= 0, do: []

  def rampup(n, t, step) do
    if t == 0 || n == 1 do
      [{:spawn, n}]
    else
      do_rampup(n, t, step, t / (n - 1), 0, [])
    end
  end

  defp do_rampup(n, remaining, step, dt, time_to_wait, actions) do
    cond do
      n <= 0 ->
        Enum.reverse(actions)

      remaining < step ->
        do_rampup(0, remaining, step, dt, time_to_wait, [{:spawn, n} | actions])

      time_to_wait >= step ->
        ttw_i = trunc(time_to_wait)
        to_wait = div(ttw_i, step) * step
        actions = [{:sleep, to_wait} | actions]
        do_rampup(n, remaining - to_wait, step, dt, time_to_wait - to_wait, actions)

      true ->
        to_spawn = ((step - time_to_wait) / dt) |> ceil() |> min(n)
        to_wait = to_spawn * dt

        if to_spawn <= 0 do
          # by that point, step - time_to_wait != 0, and then with ceil(x)
          # `to_spawn` is guaranteed to be greater than 0
          raise "unreachable"
        end

        actions = [{:spawn, to_spawn} | actions]
        do_rampup(n - to_spawn, remaining, step, dt, time_to_wait + to_wait, actions)
    end
  end
end
