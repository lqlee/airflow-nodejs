import type { FastifyInstance } from 'fastify'
import { ObjectId } from 'mongodb'
import { listDags, getDag } from '../../dag/registry.js'
import { createRun, getLatestRuns, LAST_RUN_STATES } from '../../scheduler/runs.js'
import { advanceRun } from '../../scheduler/index.js'
import { pauseDag, resumeDag, isDagPaused, getPausedDagIds } from '../../dag/pause.js'
import { getDagStats } from '../../stats/index.js'
import { backfill, BACKFILL_MAX_RUNS } from '../../scheduler/backfill.js'
import { listDagVersions, getDagSource } from '../../dag/version.js'
import { validateParams } from '../../dag/params.js'
import { normalizeCondition, conditionUris, conditionAliases, describeCondition } from '../../datasets/conditions.js'
import type { DagDefinition } from '../../dag/types.js'

/**
 * datasets: the URIs (and alias:<name> entries) the Dag consumes — a flat list, as before.
 * dataset_condition: the full condition ({ all } / { any } / { alias }); its text form: `a & (b | c)`.
 */
function datasetFields(d: DagDefinition) {
  const cond = normalizeCondition(d.datasets)
  return {
    datasets: [...conditionUris(cond), ...conditionAliases(cond).map(a => `alias:${a}`)],
    dataset_condition: cond,
    dataset_condition_text: cond ? describeCondition(cond) : null,
  }
}

export async function dagsRoutes(app: FastifyInstance): Promise<void> {
  // GET /dags — list all registered dags with pause state and their newest run
  // Filters (all optional, ANDed):
  //   ?tag=a&tag=b          Dags carrying ALL the given tags (Dag-level tags, not run tags)
  //   ?search=sales         case-insensitive substring of the Dag id, owner or a tag
  //   ?paused=true|false    paused / active Dags only
  //   ?last_run_state=failed  newest run in this state; `none` = never run
  app.get<{ Querystring: { tag?: string | string[]; search?: string; paused?: string; last_run_state?: string } }>('/dags', async (req, reply) => {
    const { search, paused: pausedParam, last_run_state: lastRunState } = req.query
    if (pausedParam !== undefined && pausedParam !== 'true' && pausedParam !== 'false') {
      return reply.status(400).send({ error: '"paused" must be true or false' })
    }
    if (lastRunState !== undefined && !(LAST_RUN_STATES as readonly string[]).includes(lastRunState)) {
      return reply.status(400).send({ error: `"last_run_state" must be one of: ${LAST_RUN_STATES.join(', ')}` })
    }
    const db = app.mongo
    const paused = await getPausedDagIds(db)
    const wanted = req.query.tag === undefined ? [] : [req.query.tag].flat()
    const needle = search?.trim().toLowerCase() ?? ''
    const matches = (d: DagDefinition) =>
      wanted.every(t => (d.tags ?? []).includes(t)) &&
      (pausedParam === undefined || paused.has(d.id) === (pausedParam === 'true')) &&
      (!needle || [d.id, d.owner ?? '', ...(d.tags ?? [])].some(v => v.toLowerCase().includes(needle)))
    const selected = listDags().filter(matches)
    const lastRuns = await getLatestRuns(db, selected.map(d => d.id))
    const dags = selected
      .filter(d => lastRunState === undefined || (lastRuns.get(d.id)?.state ?? 'none') === lastRunState)
      .map(d => ({
        id: d.id,
        schedule: d.schedule,
        schedule_mode: d.schedule ? (d.scheduleMode ?? 'trigger') : null,
        tags: d.tags ?? [],
        owner: d.owner ?? null,
        ...datasetFields(d),
        outlets: d.outlets ?? [],
        tasks: Object.keys(d.tasks),
        is_paused: paused.has(d.id),
        bundle_name: d.bundleName ?? null,
        bundle_version: d.bundleVersion ?? null,
        last_run: lastRuns.get(d.id) ?? null,
      }))
    return reply.send(dags)
  })

  // GET /dags/:dagId — get a single dag
  app.get<{ Params: { dagId: string } }>('/dags/:dagId', async (req, reply) => {
    const dag = getDag(req.params.dagId)
    if (!dag) return reply.status(404).send({ error: `Dag '${req.params.dagId}' not found` })

    const isPaused = await isDagPaused(app.mongo, dag.id)
    return reply.send({
      id: dag.id,
      schedule: dag.schedule,
      schedule_mode: dag.schedule ? (dag.scheduleMode ?? 'trigger') : null,
      trigger_interval_ms: dag.schedule && dag.scheduleMode !== 'interval' ? (dag.triggerInterval ?? 0) : null,
      tags: dag.tags ?? [],
      owner: dag.owner ?? null,
      doc_md: dag.docMd ?? null,
      catchup: dag.catchup === true,
      start_date: dag.startDate && !Number.isNaN(new Date(dag.startDate).getTime()) ? new Date(dag.startDate).toISOString() : null,
      max_active_runs: dag.maxActiveRuns ?? null,
      run_timeout_ms: dag.runTimeout ?? null,
      ...datasetFields(dag),
      outlets: dag.outlets ?? [],
      is_paused: isPaused,
      version: dag.version ?? null,
      bundle_name: dag.bundleName ?? null,
      bundle_version: dag.bundleVersion ?? null,
      groups: dag.groups
        ? Object.entries(dag.groups).map(([groupId, g]) => ({
            group_id: groupId,
            label: g.label ?? groupId,
            depends_on: g.dependsOn ?? [],
          }))
        : [],
      tasks: Object.entries(dag.tasks).map(([taskId, t]) => ({
        task_id: taskId,
        group_id: t.group ?? null,
        depends_on: t.dependsOn ?? [],
      })),
      params: dag.params
        ? Object.entries(dag.params).map(([key, p]) => ({
            name: key,
            type: p.type ?? null,
            default: p.default ?? null,
            description: p.description ?? null,
            enum: p.enum ?? null,
            minimum: p.minimum ?? null,
            maximum: p.maximum ?? null,
            pattern: p.pattern ?? null,
            required: p.default === undefined,
          }))
        : [],
    })
  })

  // GET /dags/:dagId/tasks — list all tasks for a dag with full metadata
  app.get<{ Params: { dagId: string } }>('/dags/:dagId/tasks', async (req, reply) => {
    const dag = getDag(req.params.dagId)
    if (!dag) return reply.status(404).send({ error: `Dag '${req.params.dagId}' not found` })

    const tasks = Object.entries(dag.tasks).map(([taskId, t]) => ({
      task_id: taskId,
      dag_id: dag.id,
      depends_on: t.dependsOn ?? [],
      group_id: t.group ?? null,
      // Retry / timeout
      retries: t.retries ?? 0,
      retry_delay_ms: t.retryDelay ?? 0,
      depends_on_past: t.dependsOnPast === true,
      is_short_circuit: typeof t.shortCircuit === 'function',
      trigger_dag: t.triggerDag ?? null,
      external_task: t.externalTask ?? null,
      retry_exponential_backoff: t.retryExponentialBackoff ?? null,
      max_retry_delay_ms: t.maxRetryDelay ?? null,
      priority: t.priority ?? 0,
      weight_rule: t.weightRule ?? 'absolute',
      max_active_tis: t.maxActiveTis ?? null,
      max_active_tis_per_run: t.maxActiveTisPerRun ?? null,
      has_on_retry: t.onRetry !== undefined,
      /** Callback hooks the task defines (names only — never the targets, which may hold URLs). */
      callbacks: (['onExecute', 'onSuccess', 'onFailure', 'onRetry'] as const).filter(k => t[k] !== undefined),
      is_setup: t.setup === true,
      is_teardown: t.teardown === true,
      on_failure_fail_dagrun: t.teardown === true && t.onFailureFailDagrun === true,
      pool: t.pool ?? null,
      pool_slots: t.pool ? Math.max(1, Math.floor(t.poolSlots ?? 1)) : null,
      timeout_ms: t.timeout ?? 0,
      // Task type flags
      is_mapped: Array.isArray(t.expand),
      mapped_count: Array.isArray(t.expand) ? t.expand.length : null,
      is_sensor: typeof t.poke === 'function',
      poke_interval_ms: typeof t.poke === 'function'
        ? Math.max(1_000, t.pokeInterval ?? 30_000)
        : null,
      sensor_timeout_ms: typeof t.poke === 'function'
        ? (t.sensorTimeout ?? 3_600_000)
        : null,
    }))

    return reply.send(tasks)
  })

  // POST /dags/:dagId/trigger — manually trigger a dag run (works even when paused)
  // Optional body: { conf?: Record<string, unknown>, tags?: string[], note?: string }
  app.post<{
    Params: { dagId: string }
    Body: { conf?: Record<string, unknown>; tags?: string[]; note?: string }
  }>('/dags/:dagId/trigger', async (req, reply) => {
    const dag = getDag(req.params.dagId)
    if (!dag) return reply.status(404).send({ error: `Dag '${req.params.dagId}' not found` })

    const body = req.body ?? {}

    // Validate conf is a plain object if provided
    if (body.conf !== undefined && (typeof body.conf !== 'object' || Array.isArray(body.conf) || body.conf === null)) {
      return reply.status(400).send({ error: '"conf" must be a plain JSON object (not array or primitive)' })
    }

    // Validate tags is string array if provided
    if (body.tags !== undefined && (!Array.isArray(body.tags) || body.tags.some(t => typeof t !== 'string'))) {
      return reply.status(400).send({ error: '"tags" must be an array of strings' })
    }

    // Validate typed params (if dag defines params schema) and merge defaults
    const callerConf = (body.conf as Record<string, unknown>) ?? {}
    const paramResult = validateParams(dag, callerConf)
    if (!paramResult.ok) {
      return reply.status(400).send({
        error: 'Param validation failed',
        param_errors: paramResult.errors.map(e => ({ param: e.param, message: e.message })),
      })
    }

    const db = app.mongo
    const runId = await createRun(db, dag, {
      conf: paramResult.mergedConf,  // defaults merged in
      tags: body.tags,
    })

    // Apply note if provided at trigger time
    if (body.note) {
      await db.collection('dag_runs').updateOne(
        { _id: new ObjectId(runId) },
        { $set: { note: String(body.note) } },
      )
    }

    // Execute immediately — don't wait for the next scheduler tick
    await advanceRun(db, runId)

    // Return actual state from DB (will be success/failed if tasks are fast)
    const run = await db.collection('dag_runs').findOne({ _id: new ObjectId(runId) })
    return reply.status(201).send({
      run_id: runId,
      dag_id: dag.id,
      conf: run?.conf ?? {},
      tags: run?.tags ?? [],
      note: run?.note ?? null,
      state: run?.state ?? 'queued',
    })
  })

  // POST /dags/:dagId/pause — pause scheduled execution of a dag
  app.post<{ Params: { dagId: string } }>('/dags/:dagId/pause', async (req, reply) => {
    const dag = getDag(req.params.dagId)
    if (!dag) return reply.status(404).send({ error: `Dag '${req.params.dagId}' not found` })

    await pauseDag(app.mongo, dag.id)
    return reply.send({ dag_id: dag.id, is_paused: true })
  })

  // POST /dags/:dagId/resume — resume scheduled execution of a dag
  app.post<{ Params: { dagId: string } }>('/dags/:dagId/resume', async (req, reply) => {
    const dag = getDag(req.params.dagId)
    if (!dag) return reply.status(404).send({ error: `Dag '${req.params.dagId}' not found` })

    await resumeDag(app.mongo, dag.id)
    return reply.send({ dag_id: dag.id, is_paused: false })
  })

  // GET /dags/:dagId/stats?limit=20 — run statistics for a dag
  app.get<{ Params: { dagId: string }; Querystring: { limit?: string } }>(
    '/dags/:dagId/stats',
    async (req, reply) => {
      const dag = getDag(req.params.dagId)
      if (!dag) return reply.status(404).send({ error: `Dag '${req.params.dagId}' not found` })

      const rawLimit = parseInt(req.query.limit ?? '20', 10)
      const limit = Number.isFinite(rawLimit) && rawLimit > 0 ? Math.min(rawLimit, 500) : 20

      const stats = await getDagStats(app.mongo, dag.id, limit)
      return reply.send(stats)
    },
  )

  // POST /dags/:dagId/backfill — create queued runs for every scheduled date in [start, end]
  // Body: { start: ISO string, end: ISO string }
  // Skips (dag_id, logical_date) pairs that already have a run (idempotent).
  // Returns: { created: string[], skipped: number, total_dates: number }
  app.post<{
    Params: { dagId: string }
    Body: { start: string; end: string }
  }>('/dags/:dagId/backfill', async (req, reply) => {
    const dag = getDag(req.params.dagId)
    if (!dag) return reply.status(404).send({ error: `Dag '${req.params.dagId}' not found` })

    if (!dag.schedule) {
      return reply.status(400).send({
        error: `Dag '${dag.id}' has no schedule — backfill requires a cron schedule`,
      })
    }

    const { start: startStr, end: endStr } = req.body ?? {}
    if (!startStr || !endStr) {
      return reply.status(400).send({ error: 'Body must include "start" and "end" ISO date strings' })
    }

    const start = new Date(startStr)
    const end = new Date(endStr)

    if (isNaN(start.getTime()) || isNaN(end.getTime())) {
      return reply.status(400).send({ error: '"start" and "end" must be valid ISO date strings' })
    }

    if (start > end) {
      return reply.status(400).send({ error: '"start" must be before or equal to "end"' })
    }

    try {
      const result = await backfill(app.mongo, dag, { start, end })
      return reply.status(201).send({
        backfill_id: result.backfill_id,
        dag_id: dag.id,
        created: result.created,
        created_count: result.created.length,
        skipped: result.skipped,
        total_dates: result.dates.length,
      })
    } catch (err) {
      if (err instanceof RangeError) {
        return reply.status(400).send({ error: err.message })
      }
      throw err
    }
  })

  // GET /dags/:dagId/versions — list all recorded versions for a dag (newest first)
  // Each entry includes version hash, first_seen, task_ids snapshot, and derived run_count.
  app.get<{ Params: { dagId: string } }>('/dags/:dagId/versions', async (req, reply) => {
    const { dagId } = req.params
    if (!getDag(dagId)) return reply.status(404).send({ error: `Dag '${dagId}' not found` })
    const versions = await listDagVersions(app.mongo, dagId)
    return reply.send(versions)
  })

  // GET /dags/:dagId/source?version= — source code of a specific version
  // Omit ?version to get the latest recorded source.
  app.get<{ Params: { dagId: string }; Querystring: { version?: string } }>(
    '/dags/:dagId/source',
    async (req, reply) => {
      const { dagId } = req.params
      const { version } = req.query

      const doc = await getDagSource(app.mongo, dagId, version)
      if (!doc) {
        return reply.status(404).send({
          error: version
            ? `Version '${version}' not found for dag '${dagId}'`
            : `No recorded source for dag '${dagId}'`,
        })
      }

      return reply.send({
        dag_id: doc.dag_id,
        version: doc.version,
        first_seen: doc.first_seen,
        task_ids: doc.task_ids,
        source: doc.source,
      })
    },
  )
}
