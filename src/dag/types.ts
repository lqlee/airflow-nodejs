import type { DeadlineAlert } from '../deadlines/index.js'
export interface XComHelper {
  /** Push a value under key — available to downstream tasks via pull() */
  push: (key: string, value: unknown) => Promise<void>
  /**
   * Pull a value from an upstream task.
   * - Non-mapped task: returns the single pushed value.
   * - Mapped task: returns an array of all instances' values ordered by map_index.
   */
  pull: (fromTaskId: string, key: string) => Promise<unknown>
}

export interface ConnectionHelper {
  /** Retrieve a connection by conn_id. Returns null if not found. Decrypts in worker. */
  get: (connId: string) => Promise<{
    conn_id: string
    conn_type: string
    host: string | null
    port: number | null
    schema: string | null
    login: string | null
    password: string | null
    extra: Record<string, unknown> | null
  } | null>
}

export interface VariableHelper {
  /** Retrieve a variable value by key. Returns null if not found. Decrypts secrets in worker. */
  get: (key: string) => Promise<string | null>
}

export interface TaskContext {
  dagId: string
  runId: string
  taskId: string
  /** For mapped task instances: the 0-based index of this instance. Null for non-mapped tasks. */
  mapIndex: number | null
  /** For mapped task instances: the input value for this instance. Null for non-mapped tasks. */
  mapValue: unknown
  /**
   * Trigger-time configuration passed by the caller via POST /dags/:id/trigger.
   * Empty object for scheduled/backfill runs (no caller-supplied conf).
   * Read-only — tasks should not mutate this object.
   */
  conf: Record<string, unknown>
  /** Same object as conf (Airflow `params`; param defaults are merged into conf at trigger time). */
  params: Record<string, unknown>
  /** The run's logical date — null for manual, dataset and timetable-function runs. */
  logicalDate: Date | null
  /** The period of data the run covers (scheduleMode); null when the run has no logical date. */
  dataIntervalStart: Date | null
  dataIntervalEnd: Date | null
  /** Logical date as YYYY-MM-DD (the run's creation date when it has none). */
  ds: string
  /**
   * Record a dataset event (Airflow outlet events) — optionally through an alias, which attaches the
   * dataset to that alias so Dags scheduled on `{ alias }` run. Recorded only if the task function
   * succeeds; events emitted before ctx.defer() are discarded.
   */
  emitDataset: (uri: string, opts?: { alias?: string; extra?: Record<string, unknown> }) => void
  xcom: XComHelper
  connections: ConnectionHelper
  variables: VariableHelper
  /**
   * Structured logger — writes lines to task logs with severity levels.
   * Lines are visible in the UI and filterable via `GET /logs?level=warn`.
   *
   * All methods accept a string or any JSON-serializable value.
   * Lines are prefixed: `[INFO] your message`, `[WARN] your message`, etc.
   *
   * Example:
   *   ctx.log.info('starting extraction')
   *   ctx.log.info({ records: 42, source: ctx.conf.source })
   *   ctx.log.warn('API rate limit approaching')
   *   ctx.log.error('database connection failed')
   *
   * Severity order: debug < info < warn < error
   * Filter in API: GET /dag-runs/:runId/tasks/:taskId/logs?level=warn
   */
  log: {
    debug: (msg: unknown) => void
    info:  (msg: unknown) => void
    warn:  (msg: unknown) => void
    error: (msg: unknown) => void
  }
  /**
   * Suspend this task and free its worker slot until a trigger condition is met.
   *
   * Call `ctx.defer(trigger, opts?)` from a `run:` function to:
   *   1. Immediately free the worker/pool slot (no blocking)
   *   2. Mark the task as `deferred`
   *   3. Poll `trigger(ctx)` on each scheduler tick (~5s)
   *   4. When trigger returns `true` → task resumes as `success`
   *   5. When trigger returns `false` → task re-queues after `pokeInterval`
   *
   * This is equivalent to Airflow's deferrable operators / Triggerer pattern.
   *
   * The `trigger` function runs **in the scheduler process** (not a worker fork),
   * so it must be self-contained — no closures over worker-scope imports.
   * Use `ctx.conf`, `ctx.xcom`, DB queries via the trigger's own context.
   *
   * Example — defer until an XCom value appears:
   *   run: async (ctx) => {
   *     // Start a long job, then defer instead of polling
   *     startExternalJob(ctx.conf.jobId)
   *     await ctx.defer(
   *       async (tctx) => {
   *         const status = await tctx.xcom.pull('job_status', 'status')
   *         return status === 'complete'
   *       },
   *       { timeout: 30 * 60 * 1000, interval: 10_000 }
   *     )
   *   }
   *
   * @param trigger  Function polled until it returns true. Receives the same ctx.
   * @param opts.timeout   Max ms to wait before failing. Default: task-level timeout.
   * @param opts.interval  Ms between trigger polls. Default: 10_000 (10s). Min: 100ms.
   */
  defer: (
    trigger: (ctx: Omit<TaskContext, 'defer'>) => Promise<boolean>,
    opts?: { timeout?: number; interval?: number }
  ) => Promise<never>  // throws DeferSignal — caller's run: fn must not catch it
}

/** A dataset condition — see DagDefinition.datasets and src/datasets/conditions.ts. */
export type DatasetCondition =
  | string
  | { all: DatasetCondition[] }
  | { any: DatasetCondition[] }
  | { alias: string }

/**
 * A callback target (Airflow callbacks and notifiers): a function, an object with `notify(info)`,
 * or a webhook URL that receives a JSON POST. Fire-and-forget with a 10s timeout; errors are logged.
 */
export type Notifier<I> = string | ((info: I) => unknown) | { notify: (info: I) => unknown }
/** One notifier or several (all fire, in parallel). */
export type Callbacks<I> = Notifier<I> | Notifier<I>[]

/** Passed to a task's onExecute / onSuccess / onFailure / onRetry callbacks. */
export interface TaskCallbackInfo {
  dagId: string
  runId: string
  taskId: string
  mapIndex: number | null
  /** The attempt (1-based) that started, succeeded, failed, or — for onRetry — just failed. */
  tryNumber: number
  maxRetries: number
  state: 'running' | 'success' | 'failed' | 'up_for_retry'
  /** The failure message (onFailure / onRetry); null otherwise. */
  error: string | null
}

/** Passed to a task's `onRetry` callback. */
export interface RetryCallbackInfo extends TaskCallbackInfo {
  error: string
}

/** Passed to a Dag's onSuccess / onFailure callbacks (functions and `notify` objects). */
export interface RunCallbackInfo {
  dagId: string
  runId: string
  state: 'success' | 'failed'
  logicalDate: Date | null
  conf: Record<string, unknown>
  tags: string[]
  endedAt: Date
}

/**
 * Controls when a task is allowed to run based on the states of its upstream tasks.
 *
 * | Rule          | Run when upstreams are…                          |
 * |---------------|--------------------------------------------------|
 * | `all_success` | **Default.** All succeeded.                      |
 * | `all_failed`  | All failed (or skipped).                         |
 * | `all_done`    | All finished (any terminal: success/failed/skip). |
 * | `one_success` | At least one succeeded.                          |
 * | `one_failed`  | At least one failed.                             |
 * | `none_failed` | None failed (all success or skipped).            |
 * | `one_done`    | At least one succeeded or failed.                |
 * | `none_skipped`| None skipped (all success or failed).           |
 * | `all_skipped` | All skipped.                                     |
 * | `none_failed_min_one_success` | None failed, at least one succeeded. |
 * | `all_done_min_one_success`    | None skipped, at least one succeeded. |
 * | `all_done_setup_success` | All finished, and (if it has setup upstreams) at least one setup succeeded. **Default for teardown tasks.** |
 * | `always`      | Run immediately, regardless of upstream state (even while they are still running). |
 *
 * Every rule except `always` waits until ALL upstreams are terminal.
 * Tasks whose rule can never be satisfied are automatically marked `skipped`
 * so the run can still reach a terminal state.
 *
 * There is no `upstream_failed` state: a task skipped because an upstream failed is
 * indistinguishable from a branch skip, so `all_skipped` / `none_failed_min_one_success`
 * treat a cascade-skipped upstream as skipped.
 */
export type TriggerRule =
  | 'all_success'   // default — all upstreams succeeded
  | 'all_failed'    // all upstreams failed (or skipped)
  | 'all_done'      // all upstreams finished (any terminal state)
  | 'one_success'   // at least one upstream succeeded
  | 'one_failed'    // at least one upstream failed
  | 'none_failed'   // no upstream failed (success or skipped only)
  | 'one_done'      // at least one upstream succeeded or failed
  | 'none_skipped'  // no upstream skipped
  | 'all_skipped'   // all upstreams skipped
  | 'none_failed_min_one_success'  // none failed and at least one succeeded
  | 'all_done_min_one_success'     // none skipped and at least one succeeded
  | 'all_done_setup_success'  // all done; needs ≥1 successful setup upstream (teardown default)
  | 'always'        // ignore upstream state; run immediately

/**
 * XCom-driven dynamic expand source.
 * The scheduler reads `key` from the XCom of task `from` after it succeeds,
 * and creates one mapped instance per element of the returned array.
 */
export interface DynamicExpand {
  /** Task id of the upstream task that pushed the list to XCom. */
  from: string
  /** XCom key holding the array to fan out over. */
  key: string
}

/**
 * A typed DAG parameter definition.
 * Validated at trigger time before the run is created.
 * Equivalent to Airflow's `Param` class.
 */
export interface ParamDefinition {
  /** JSON Schema type. Validated if provided. */
  type?: 'string' | 'number' | 'integer' | 'boolean' | 'array' | 'object'
  /** Default value used when caller doesn't supply this param. Omit to make param required. */
  default?: unknown
  /** Human-readable description shown in API docs and UI. */
  description?: string
  /** Restrict to one of these exact values. */
  enum?: unknown[]
  /** Minimum value (number/integer only). */
  minimum?: number
  /** Maximum value (number/integer only). */
  maximum?: number
  /** Regex pattern the value must match (string only). */
  pattern?: string
}

export interface TaskDefinition {
  dependsOn?: string[]
  group?: string           // optional TaskGroup membership — label only, no scheduler impact
  /** Resource pool name — limits concurrency for this task across all runs. */
  pool?: string
  /**
   * Trigger rule — controls when this task runs based on upstream states.
   * Default: 'all_success' (all upstream tasks must succeed).
   * See TriggerRule type for all options.
   */
  triggerRule?: TriggerRule
  /**
   * Priority weight — higher values run before lower values when multiple tasks
   * are ready simultaneously (e.g. under a constrained pool or global concurrency limit).
   * Default: 0. Negative values allowed (lower priority than default).
   * Equivalent to Airflow's `priority_weight`.
   *
   * Example: make a critical task run before others in the same DAG:
   *   critical_step: { priority: 10, run: async () => doImportantWork() }
   *   background_step: { priority: -5, run: async () => doCleanup() }
   */
  priority?: number
  /**
   * How `priority` is turned into the effective claim order (Airflow `weight_rule`).
   *  - `absolute` (default): the task's own `priority`. NOTE: Airflow defaults to `downstream`.
   *  - `downstream`: own priority + priorities of every task downstream of it, so tasks
   *    with more work depending on them are claimed first.
   *  - `upstream`: own priority + priorities of every task upstream of it, so deeper
   *    tasks are claimed first.
   * Each related task is counted once, however many paths lead to it.
   */
  weightRule?: 'absolute' | 'downstream' | 'upstream'
  /**
   * Setup task (Airflow `@setup`): provisions a resource that a teardown releases.
   * Runs like any task; a teardown that depends on it only runs if at least one of its
   * setups succeeded.
   */
  setup?: boolean
  /**
   * Teardown task (Airflow `@teardown`): releases resources. List its setup(s) AND the work
   * tasks it cleans up after in `dependsOn` — it waits only for those declared upstreams
   * (Airflow's implicit "scope" between setup and teardown is not inferred).
   *  - Default `triggerRule` is `all_done_setup_success`: runs after upstreams finish, even
   *    if work failed; skipped when every setup failed/was skipped.
   *  - Not skipped by a ShortCircuit or by an unselected branch.
   *  - A failed teardown does not fail the run unless `onFailureFailDagrun` is set.
   *  - Dropped (not run) if the run is cancelled or hits `runTimeout`.
   */
  teardown?: boolean
  /** Teardown only: fail the run when this teardown fails (Airflow `on_failure_fail_dagrun`). Default false. */
  onFailureFailDagrun?: boolean
  /**
   * Max instances of THIS task running at once across ALL runs of the Dag
   * (Airflow `max_active_tis_per_dag`). Others stay queued. Default: unlimited.
   */
  maxActiveTis?: number
  /**
   * Max instances of this task running at once within ONE run — throttles mapped
   * tasks (Airflow `max_active_tis_per_dagrun`). Default: unlimited.
   */
  maxActiveTisPerRun?: number
  /**
   * Callbacks (Airflow `on_execute_callback`, `on_success_callback`, `on_failure_callback`,
   * `on_retry_callback`). onRetry fires for each failed try that will be retried, onFailure only for
   * the final failure (including timeouts and lost heartbeats). Each takes a function, a `{ notify }`
   * object, a webhook URL, or a list of them.
   *
   * They run in the scheduler, whichever executor ran the task: the result write flags the instance
   * and the scheduler fires the callback once, fire-and-forget with a 10s timeout. A callback error is
   * logged and never changes the task. Marking a task by hand fires no callback (as in Airflow).
   */
  onExecute?: Callbacks<TaskCallbackInfo>
  onSuccess?: Callbacks<TaskCallbackInfo>
  onFailure?: Callbacks<TaskCallbackInfo>
  onRetry?: Callbacks<RetryCallbackInfo>
  /**
   * Run only if this task succeeded (or was skipped) in the previous run of the Dag
   * (Airflow `depends_on_past`). Previous run = latest earlier non-cancelled run by
   * logical date. The first run, and a previous run lacking this task, pass. A failed
   * previous instance blocks this one until it is cleared and succeeds.
   */
  dependsOnPast?: boolean
  retries?: number        // max retry attempts (default: 0 = no retries)
  retryDelay?: number     // ms to wait before requeuing (default: 0)
  /**
   * Exponential backoff multiplier for retries (Airflow `retry_exponential_backoff`).
   * Delay before retry N (0-based) = retryDelay × multiplier^N, e.g. retryDelay 1000 +
   * multiplier 2 → 1s, 2s, 4s… Values <= 1 disable backoff (fixed retryDelay).
   * Capped by `maxRetryDelay` when set. Applies in local-executor mode only.
   */
  retryExponentialBackoff?: number
  /** Upper bound in ms for the backed-off retry delay (Airflow `max_retry_delay`). */
  maxRetryDelay?: number
  /**
   * Pool slots this task occupies while running (Airflow `pool_slots`). Default: 1.
   * Only meaningful with `pool`. Values above the pool size are clamped to the pool size.
   */
  poolSlots?: number
  timeout?: number        // ms before worker is killed and task marked failed (default: no timeout)
  run?: (ctx: TaskContext) => Promise<unknown>
  /**
   * Literal expand (Branch A): fan out this task over a static array of values.
   * One task_instance is created per value at run-creation time.
   * ctx.mapIndex (0-based) and ctx.mapValue are injected into each instance.
   * Downstream tasks that depend_on a mapped task wait for ALL instances to succeed.
   *
   * Example:
   *   expand: ['us-east-1', 'us-west-2', 'eu-west-1']
   *
   * XCom-driven (Branch B): fan out over a list produced at runtime by an upstream task.
   * The upstream task must push a JSON array to XCom before this task runs.
   * The scheduler reads the XCom value after the source task succeeds and creates
   * one instance per element. If the source pushes an empty array, this task is skipped.
   *
   * Example:
   *   // Upstream task pushes: await ctx.xcom.push('files', ['/a.csv', '/b.csv'])
   *   expand: { from: 'upstream_task', key: 'files' }
   *
   * Cannot be combined with literal expand (array form).
   */
  expand?: unknown[] | DynamicExpand

  /**
   * Branch task: run a function that returns the task_id(s) to continue with.
   * All other tasks that directly depend on this branch task are automatically skipped.
   *
   * The function receives the same TaskContext as `run`.
   * Return a single task_id string or an array of task_id strings.
   * Returning an empty array or null skips all downstream tasks.
   *
   * Example:
   *   branch: async (ctx) => {
   *     const score = await ctx.xcom.pull('scorer', 'score') as number
   *     return score > 0.9 ? 'fast_path' : 'slow_path'
   *   }
   *
   * Join tasks (downstream of both branches) should use triggerRule: 'none_failed'
   * so they still run even when one branch was skipped.
   *
   * Cannot be combined with `run`, `poke`, `shell`, `python`, `java`, `container`, or `kubernetes`.
   */
  branch?: (ctx: TaskContext) => Promise<string | string[] | null>

  /**
   * ShortCircuit (Airflow `ShortCircuitOperator`): run a condition; if it returns a falsy
   * value, EVERY downstream task (direct and transitive) is skipped regardless of its
   * trigger rule. Truthy → downstream proceeds normally. The function receives the same
   * TaskContext as `run` and runs in a worker like `run`.
   *
   * Example:
   *   shortCircuit: async (ctx) => (await ctx.xcom.pull('check', 'new_rows')) > 0
   *
   * Cannot be combined with `run`, `poke`, `branch`, `shell`, `python`, `java`,
   * `container`, `kubernetes`, `triggerDag` or `externalTask`.
   */
  shortCircuit?: (ctx: TaskContext) => Promise<unknown>

  /**
   * TriggerDagRun (Airflow `TriggerDagRunOperator`): start a run of another Dag.
   * Runs in the scheduler process (no worker). The new run's id is pushed to XCom key
   * `triggered_run_id`. With `waitForCompletion` the task stays `deferred` (no slot held)
   * until the triggered run is terminal: success → task succeeds; failed/cancelled → task
   * fails. Poll interval = `pokeInterval` (default 10s, min 1s); deadline = `timeout`.
   * A Dag cannot trigger itself. Cannot be combined with other task types.
   */
  triggerDag?: {
    dagId: string
    /** Static JSON conf for the triggered run. */
    conf?: Record<string, unknown>
    /** Wait for the triggered run to finish. Default: false (fire and forget). */
    waitForCompletion?: boolean
  }

  /**
   * ExternalTaskSensor (Airflow `ExternalTaskSensor`): wait until a run — or one task of a
   * run — of another Dag reaches an allowed state. Runs in the scheduler process; stays
   * `deferred` between checks. Poll interval = `pokeInterval` (default 30s, min 1s);
   * deadline = `sensorTimeout` (default 1h). Fails fast if the Dag/task is not registered.
   * Cannot be combined with other task types.
   */
  externalTask?: {
    dagId: string
    /** Task to watch; omit to watch the whole Dag run. */
    taskId?: string
    /**
     * Which external run to watch. 'latest' (default) = the most recently created run;
     * 'logical_date' = the run with the same logical_date as this run (this run must have one).
     */
    match?: 'latest' | 'logical_date'
    /** States that satisfy the sensor. Default: ['success']. */
    allowedStates?: string[]
    /** States that fail the sensor immediately. Default: [] (wait until timeout, like Airflow). */
    failedStates?: string[]
  }

  /**
   * Sensor mode: if present, this task polls a condition instead of running once.
   * Return true → task succeeds; return false → task requeues after pokeInterval.
   * `run` should be omitted for sensor tasks.
   */
  poke?: (ctx: TaskContext) => Promise<boolean>
  /** ms between poke attempts when poke() returns false. Default: 30 000 (30s). Min: 1 000. */
  pokeInterval?: number
  /** ms total deadline for sensor; exceeding it marks the task failed. Default: 3 600 000 (1h). */
  sensorTimeout?: number

  /**
   * Shell task: run a shell command instead of a JS function.
   * The command string is passed to the interpreter via `-c`.
   *
   * Supported interpreters (must be installed in the runtime environment):
   *   'bash'  — default; pre-installed in the official airflow-nodejs image (Debian slim)
   *   'sh'    — always available (POSIX shell)
   *   'zsh'   — install via apt-get if available
   *   'tcsh'  — install via apt-get if available
   *   Any absolute path, e.g. '/usr/bin/python3'
   *   'zsh'   — if installed
   *   'tcsh'  — if installed
   *   'fish'  — if installed
   *   Any absolute path, e.g. '/usr/local/bin/python3'
   *
   * stdout/stderr are captured and written to task logs.
   * Exit code 0 = success; non-zero = failure (message includes exit code + stderr).
   *
   * Environment variables available inside the command:
   *   DAG_ID, RUN_ID, TASK_ID  — from the current task context
   *
   * Cannot be combined with `run` or `poke`.
   */
  shell?: {
    command: string
    /** Shell interpreter binary name or absolute path. Default: 'bash' */
    interpreter?: string
    /** Working directory for the command. Default: process.cwd() */
    cwd?: string
    /** Additional environment variables merged with process.env */
    env?: Record<string, string>
    /** Timeout in ms (overrides task-level timeout for shell execution). */
    timeout?: number
  }

  /**
   * Python task: run inline Python code or a .py script file.
   *
   * Provide exactly one of `code` (inline) or `script` (file path).
   *
   * Inline code example:
   *   python: { code: 'print("hello from python")' }
   *
   * Script file example (path relative to cwd or absolute):
   *   python: { script: '/app/dags/scripts/my_job.py', args: ['--env', 'prod'] }
   *
   * Environment variables injected automatically:
   *   DAG_ID, RUN_ID, TASK_ID  — readable via os.environ
   *
   * Interpreter defaults to 'python3'. Use 'python' or an absolute path to
   * target a specific installation.
   *
   * stdout/stderr are captured line-by-line to task logs.
   * Exit code 0 = success; non-zero = failure.
   *
   * NOTE: python3 is NOT included in the default airflow-nodejs image.
   * Use the python variant image: docker build -f Dockerfile.python -t airflow-nodejs:python .
   * Or set interpreter to any python binary already present in your runtime.
   *
   * Cannot be combined with `run`, `poke`, or `shell`.
   */
  python?: {
    /** Inline Python code string — passed via `python3 -c`. Mutually exclusive with `script`. */
    code?: string
    /** Path to a .py script file — passed as positional arg. Mutually exclusive with `code`. */
    script?: string
    /** Extra positional arguments appended after the script path (ignored for inline code). */
    args?: string[]
    /** Python interpreter binary name or absolute path. Default: 'python3' */
    interpreter?: string
    /** Working directory for the Python process. Default: process.cwd() */
    cwd?: string
    /** Additional environment variables merged with process.env */
    env?: Record<string, string>
    /** Timeout in ms. Default: task-level timeout or no timeout. */
    timeout?: number
  }

  /**
   * Java task: run a .jar file or a class from a classpath.
   *
   * The JRE/JDK must be present in the runtime environment — Java is NOT bundled
   * in the default airflow-nodejs images due to size (~250 MB). Options:
   *   1. Use a custom base image that includes Java
   *   2. Volume-mount a JRE into the container and set `java.binary`
   *   3. Run the container on a host that has Java installed and set `java.binary`
   *
   * JAR example:
   *   java: { jar: '/app/dags/jobs/my-etl.jar', args: ['--date', '2024-01-01'] }
   *
   * Class + classpath example:
   *   java: { mainClass: 'com.example.MyJob', classpath: ['/app/lib/my-lib.jar', '/app/classes'] }
   *
   * Environment variables injected automatically:
   *   DAG_ID, RUN_ID, TASK_ID  — readable via System.getenv()
   *
   * stdout/stderr are captured line-by-line to task logs.
   * Exit code 0 = success; non-zero = failure.
   *
   * Cannot be combined with `run`, `poke`, `shell`, or `python`.
   */
  java?: {
    /** Path to a .jar file to execute (mutually exclusive with mainClass). */
    jar?: string
    /** Fully-qualified main class name (mutually exclusive with jar). Requires classpath. */
    mainClass?: string
    /** Classpath entries (files or directories) joined with ':'. Used with mainClass. */
    classpath?: string[]
    /** Extra arguments passed after the jar/class. */
    args?: string[]
    /** JVM flags passed before the jar/class, e.g. ['-Xmx512m', '-Denv=prod'] */
    jvmArgs?: string[]
    /** Java binary path. Default: 'java' (must be on PATH or set to absolute path). */
    binary?: string
    /** Working directory. Default: process.cwd() */
    cwd?: string
    /** Additional environment variables merged with process.env */
    env?: Record<string, string>
    /** Timeout in ms. Default: task-level timeout or no timeout. */
    timeout?: number
  }

  /**
   * Container task: run the task inside a Docker container.
   * The server must have access to the Docker socket:
   *   docker run -v /var/run/docker.sock:/var/run/docker.sock \
   *              --group-add $(stat -c %g /var/run/docker.sock) \
   *              airflow-nodejs:local
   *
   * The container is ephemeral (--rm). It exits when the command finishes.
   * Exit code 0 = success; non-zero = failure.
   * stdout/stderr are captured line-by-line to task logs.
   *
   * Environment variables injected automatically:
   *   DAG_ID, RUN_ID, TASK_ID  — same as shell/python/java tasks
   *
   * Example:
   *   container: {
   *     image: 'python:3.13-slim',
   *     command: ['python', '-c', 'print("hello from container")'],
   *   }
   *
   * XCom between container tasks: not supported (container has no MongoDB access).
   * Use shared volumes or environment variables to pass data between tasks.
   *
   * Cannot be combined with `run`, `poke`, `shell`, `python`, or `java`.
   */
  container?: {
    /**
     * Docker image to run. Must be pullable in the runtime environment.
     * On Walmart network use the internal mirror prefix:
     *   generic.ci.artifacts.walmart.com/hub-docker-release-remote/<image>
     */
    image: string
    /**
     * docker run --pull policy: 'missing' (Docker's default — pull if not local), 'always', or 'never'
     * (fail at once when the image is not local — for air-gapped hosts using requiredImages tarballs).
     */
    pull?: 'missing' | 'always' | 'never'
    /** Command + args passed to the container. Overrides the image's default CMD. */
    command?: string[]
    /** Additional environment variables merged with DAG_ID/RUN_ID/TASK_ID. */
    env?: Record<string, string>
    /**
     * Volume mounts: host-path:container-path pairs, e.g.
     *   ['/data/input:/input', '/data/output:/output']
     * The dags/ volume is NOT automatically mounted — add it here if needed.
     */
    volumes?: string[]
    /** Working directory inside the container. */
    workdir?: string
    /** docker run --network value. Default: 'bridge'. */
    network?: string
    /**
     * Port mappings: host-port:container-port pairs, e.g.
     *   ['8888:8888', '5000:5000']
     *   ['127.0.0.1:8888:8888']   — bind to localhost only (more secure)
     *
     * Mapped ports are accessible on the host while the container is running.
     * Useful for Jupyter notebooks, web servers, debuggers, etc.
     *
     * Example — Jupyter session accessible at http://localhost:8888:
     *   ports: ['8888:8888']
     *   command: ['jupyter', 'notebook', '--ip=0.0.0.0', '--no-browser',
     *             '--NotebookApp.token=', '--NotebookApp.password=']
     */
    ports?: string[]
    /**
     * Memory limit for the container.
     * Accepts Docker memory strings: '512m', '2g', '1024m', etc.
     * Maps to `docker run --memory`.
     * Default: no limit (uses host available memory).
     *
     * Example: memory: '2g'   → container OOMs and exits if it exceeds 2 GB
     */
    memory?: string
    /**
     * Memory + swap limit. Must be >= memory.
     * '0' disables swap. Default: 2× memory (Docker default).
     * Maps to `docker run --memory-swap`.
     *
     * Example: memorySwap: '2g'  → same as memory, effectively disables swap
     */
    memorySwap?: string
    /**
     * Number of CPUs the container may use (fractional allowed).
     * Maps to `docker run --cpus`.
     * Default: no limit (uses all available CPUs).
     *
     * Example: cpus: '0.5'  → container gets at most half a CPU
     */
    cpus?: string
    /**
     * Writable layer (disk) size limit for the container filesystem.
     * Only supported on overlay2 storage driver with dm or xfs quota.
     * Accepts Docker size strings: '10g', '500m'.
     * Maps to `docker run --storage-opt size=<value>`.
     * Default: no limit.
     *
     * Note: requires the Docker daemon to be configured with storage quotas.
     * On most dev setups this is a no-op; use volumes for reliable disk limits.
     *
     * Example: storageSize: '10g'
     */
    storageSize?: string
    /** Timeout in ms. Default: task-level timeout or no timeout. */
    timeout?: number
  }

  /**
   * Kubernetes task: run the task as an ephemeral Pod on a Kubernetes cluster.
   *
   * Requires `kubectl` on PATH, configured with a valid kubeconfig.
   * The Pod is created with `--restart=Never --rm --attach` so kubectl blocks
   * until the Pod exits, streams stdout/stderr to task logs, and auto-deletes.
   *
   * Exit code 0 = success; non-zero = failure.
   *
   * Supported clusters (anything kubectl can reach):
   *   - Local:  minikube, kind, k3d, Rancher Desktop
   *   - AWS:    EKS  (aws eks update-kubeconfig)
   *   - GCP:    GKE  (gcloud container clusters get-credentials)
   *   - Azure:  AKS  (az aks get-credentials)
   *   - Anywhere with a valid kubeconfig / in-cluster service account
   *
   * Environment variables injected automatically (same as container tasks):
   *   DAG_ID, RUN_ID, TASK_ID
   *
   * NOTE: `ports` is intentionally NOT supported — kubectl does not have a
   * host-port mapping flag equivalent to `docker run -p`. Use a Service or
   * port-forward separately if you need port access to a long-running Pod.
   *
   * Example:
   *   kubernetes: {
   *     image: 'python:3.13-slim',
   *     command: ['python3', '-c', 'print("hello from k8s")'],
   *     namespace: 'airflow',
   *     memory: '512Mi',
   *     cpu: '500m',
   *   }
   *
   * Cannot be combined with `run`, `poke`, `shell`, `python`, `java`, or `container`.
   */
  kubernetes?: {
    /** Container image to run. */
    image: string
    /**
     * Command + args override (equivalent to container's `command`).
     * Passed after `--` to kubectl run.
     */
    command?: string[]
    /**
     * Kubernetes namespace. Default: 'default'.
     * Override via KUBECTL_NAMESPACE env var or set here.
     */
    namespace?: string
    /**
     * Pod name prefix. RFC-1123 safe characters only (lowercase, hyphens).
     * The executor appends a unique suffix automatically.
     * Default: 'airflow-task'.
     */
    podName?: string
    /**
     * Memory request AND limit (same value for both).
     * Kubernetes memory format: '512Mi', '2Gi', '256Mi'.
     * Maps to --requests=memory=<value> --limits=memory=<value>.
     */
    memory?: string
    /**
     * CPU request AND limit (same value for both).
     * Kubernetes CPU format: '500m' (millicores) or '1' (cores).
     * Maps to --requests=cpu=<value> --limits=cpu=<value>.
     */
    cpu?: string
    /**
     * Service account name to bind to the Pod.
     * Useful for granting AWS/GCP IAM via IRSA/Workload Identity.
     */
    serviceAccount?: string
    /** Additional environment variables merged with DAG_ID/RUN_ID/TASK_ID. */
    env?: Record<string, string>
    /** kubeconfig file path. Default: ~/.kube/config (kubectl default). */
    kubeconfig?: string
    /** kubectl context to use. Default: current context in kubeconfig. */
    context?: string
    /** Timeout in ms. Default: task-level timeout or no timeout. */
    timeout?: number
  }

  /**
   * Human-in-the-Loop: when true, the task parks at 'queued' until a human
   * approves or rejects via POST /hitl/:runId/:taskId.
   * Approved → task executes (or succeeds immediately if no `run` body).
   * Rejected → task marked 'failed'; run fails.
   */
  requiresApproval?: boolean
  /** Optional prompt shown to the approver in the UI / API. */
  hitlPrompt?: string
}

/**
 * A named group of tasks. Tasks declare membership via `group: 'groupId'`.
 * Groups can declare dependencies on other groups — the loader expands these
 * into task-level `depends_on` edges before registration.
 */
export interface TaskGroupDefinition {
  /** Human-readable label shown in the UI */
  label?: string
  /** This group's tasks wait until all tasks in each listed group complete */
  dependsOn?: string[]
}

/**
 * A timetable function computes when the next run should fire.
 *
 * @param lastRunAt  - The time the most recent run was created, or null if no
 *                     runs have been created yet (first ever fire).
 * @returns          - A Date for the next fire time, or null to stop scheduling
 *                     permanently (no more runs will be created).
 *
 * The function is called on every scheduler tick (~5s). It must return quickly
 * and must not throw — exceptions are caught and logged, treated as null.
 *
 * Constraints:
 *  - Granularity floor is the scheduler poll interval (~5s).
 *  - No data-interval semantics (unlike Apache Airflow's Timetable).
 *    Use `lastRunAt` to decide when the next run should occur.
 *  - Cannot be combined with `schedule` (cron). Use one or the other.
 *
 * Examples:
 *
 *   // Every 30 minutes:
 *   timetable: (last) => new Date((last ?? new Date()).getTime() + 30 * 60 * 1000)
 *
 *   // Weekdays only at 09:00 UTC:
 *   timetable: (last) => {
 *     const next = new Date(); next.setUTCHours(9, 0, 0, 0);
 *     if (next <= (last ?? new Date(0))) next.setUTCDate(next.getUTCDate() + 1);
 *     while (next.getUTCDay() === 0 || next.getUTCDay() === 6)
 *       next.setUTCDate(next.getUTCDate() + 1);
 *     return next;
 *   }
 *
 *   // Run 5 times total then stop:
 *   timetable: (last, runCount) => runCount >= 5 ? null :
 *     new Date((last ?? new Date()).getTime() + 10_000)
 */
export type TimetableFn = (lastRunAt: Date | null, runCount: number) => Date | null | Promise<Date | null>

export interface DagDefinition {
  id: string
  schedule: string | null  // cron expression, or null for manual-only
  /**
   * Custom timetable function — alternative to cron `schedule`.
   * Cannot be combined with `schedule`. Set `schedule: null` when using timetable.
   * See TimetableFn above for full documentation and examples.
   */
  timetable?: TimetableFn
  /**
   * Create a run for every scheduled occurrence missed since `startDate` (or since the
   * last catch-up run), not just the latest (Airflow `catchup`). Default: false.
   * Catch-up Dags are driven by the scheduler tick (≤5s late) instead of node-cron, run in
   * UTC like backfill, and stamp each run's `logical_date` with its scheduled time.
   * Needs a cron `schedule`. Combine with `maxActiveRuns` to throttle the replay.
   */
  catchup?: boolean
  /**
   * How a cron `schedule` maps to each run's logical_date and data interval (Airflow timetables):
   *   'trigger' (default, Airflow 3 CronTriggerTimetable): a run per cron time T, logical_date = T,
   *       data_interval = [T - triggerInterval, T].
   *   'interval' (Airflow CronDataIntervalTimetable): a run per period between cron times, started when
   *       the period ends — data_interval = [prev(T), T], logical_date = prev(T).
   * Templates and task code see the interval as data_interval_start / data_interval_end.
   */
  scheduleMode?: 'trigger' | 'interval'
  /** 'trigger' mode only: ms the data interval reaches back before the trigger time. Default 0. */
  triggerInterval?: number
  /** First scheduled time to catch up from (ISO string or Date). Only used with `catchup`. */
  startDate?: string | Date
  /**
   * Max concurrently active (running) runs of this Dag (Airflow `max_active_runs`).
   * Extra runs stay `queued` until a slot frees. Default: unlimited.
   */
  maxActiveRuns?: number
  /**
   * Fail a run that has been running longer than this many ms (Airflow `dagrun_timeout`).
   * Queued time does not count. Non-terminal tasks are marked failed.
   */
  runTimeout?: number
  /** Free-form labels for filtering Dags (Airflow `tags`); `GET /dags?tag=x`. Distinct from run-level tags. */
  tags?: string[]
  /** Owning team or person (Airflow `owner`). Informational. */
  owner?: string
  /** Markdown documentation shown with the Dag (Airflow `doc_md`). */
  docMd?: string
  /**
   * ms — alias for `deadline: { name: 'sla', reference: 'queued_at', interval: sla }`. A run that has not
   * succeeded this long after it was queued gets an SLA alert (GET /sla-alerts, the UI banner).
   */
  sla?: number
  /**
   * Deadline alerts (Airflow `DeadlineAlert`): fire the callback when a run has not succeeded by
   * reference + interval. References: 'logical_date', 'queued_at', { fixed }, { averageRuntime }.
   * See src/deadlines/index.ts.
   */
  deadline?: DeadlineAlert | DeadlineAlert[]
  version?: string         // sha256[:12] of the dag source file — stamped by the loader
  /** Dag bundle it was parsed from and that bundle's version (null: local, unversioned) — stamped by dag/sync.ts. */
  bundleName?: string | null
  bundleVersion?: string | null
  /**
   * Typed parameter definitions — validated at trigger time.
   * Caller supplies values via POST /dags/:id/trigger body.conf.
   * Missing required params (no default) → 400 error.
   * Type/range/enum violations → 400 error with descriptive message.
   * Defaults are merged into conf before the run is created.
   *
   * Example:
   *   params: {
   *     env:   { type: 'string', enum: ['dev','staging','prod'], default: 'dev' },
   *     count: { type: 'integer', minimum: 1, maximum: 100, default: 10 },
   *     name:  { type: 'string', description: 'Required — no default' },
   *   }
   */
  params?: Record<string, ParamDefinition>
  tasks: Record<string, TaskDefinition>
  /** Optional TaskGroup definitions. Tasks opt-in via task.group = 'groupId'. */
  groups?: Record<string, TaskGroupDefinition>
  /**
   * Dataset URIs this dag PRODUCES when it completes successfully.
   * e.g. ['s3://bucket/users/', 'pg://mydb/orders']
   */
  outlets?: string[]
  /**
   * Datasets this Dag CONSUMES (Airflow asset schedule). A list of URIs runs the Dag when ALL of them
   * have a new event since its last dataset run. A condition object combines them:
   *   { all: [...] }  every one (a & b)       { any: [...] }  at least one (a | b)
   *   { alias: 'n' }  any dataset a task attached to alias n at runtime (ctx.emitDataset(uri, { alias }))
   * e.g. { any: ['s3://raw/a', { all: ['pg://x', 'pg://y'] }] }. Many events still make one run.
   * With a cron `schedule` too, the Dag runs on either (Airflow AssetOrTimeSchedule); dataset runs have
   * no logical date.
   */
  datasets?: string[] | DatasetCondition

  /**
   * Docker images required by container tasks in this dag.
   * Each entry is either:
   *   - A path to a .tar file (relative to dags/ or absolute):
   *       './images/python-3.13-slim.tar'
   *     The server runs `docker load -i <path>` when the dag is loaded.
   *     Users export images offline: docker save python:3.13-slim -o python-3.13-slim.tar
   *
   *   - A plain image name (must already be present in the local Docker daemon):
   *       'python:3.13-slim'
   *     No action taken — the image is expected to exist at task execution time.
   *
   * Loading is idempotent — if the image from the tar is already present,
   * docker load is a no-op (fast check, no re-extraction).
   *
   * If the Docker socket is not available, load is skipped with a warning.
   */
  requiredImages?: string[]

  /**
   * Called once when a run succeeds / fails (Airflow Dag `on_success_callback` / `on_failure_callback`).
   * A function or `{ notify }` object receives a RunCallbackInfo. A webhook URL receives
   * { dag_id, run_id, state, logical_date, conf, tags, ended_at } — delivery is fire-and-forget with a
   * 5s timeout, failures are logged, not retried. Only trusted authors can set these; never accept
   * caller-supplied URLs at trigger time. A list fires every entry.
   */
  onSuccess?: Callbacks<RunCallbackInfo>
  onFailure?: Callbacks<RunCallbackInfo>
}

/** Helper to define a Dag with full TypeScript inference */
export function dag(def: DagDefinition): DagDefinition {
  return def
}
