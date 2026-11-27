/**
 * Run version pinning (versioned Dag bundles): a run keeps executing the Dag version it was created
 * with after the bundle moves on; clear with run_on_latest_version moves it to the current version.
 * Runs from the local (unversioned) Dag folder follow the latest parse.
 */
import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest'
import { MongoClient, ObjectId, type Db } from 'mongodb'
import { mkdtemp, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { FastifyInstance } from 'fastify'
import { runDagProcessor, resetDagProcessor, stopDagProcessor } from '../processor.js'
import { syncDagsFromDb, resetDagSync } from '../sync.js'
import { clearRegistry, getDag } from '../registry.js'
import { getDagForRun, resetPinning } from '../pinning.js'
import { resetBundleManager } from '../bundles/index.js'
import { createRun } from '../../scheduler/runs.js'
import { advanceRun } from '../../scheduler/index.js'
import { waitFor } from '../../scheduler/__tests__/wait-for.js'
import { buildServer } from '../../api/server.js'
import { signTaskToken } from '../../execution/token.js'

const MONGO_URL = process.env.MONGO_URL ?? 'mongodb://localhost:27017'
let client: MongoClient
let db: Db
let app: FastifyInstance
let dir: string
const savedEnv = { ...process.env }

/** Dag `pin`: task a pushes `label` to XCom; extra tasks change the task set. */
const dagFile = (label: string, extraTasks = '') => `
export default {
  id: 'pin',
  schedule: null,
  tasks: {
    a: { run: async (ctx) => { await ctx.xcom.push('label', '${label}') } },
    ${extraTasks}
  },
}
`

/**
 * Dag `pin` whose task a always fails. Its onFailure callback appends `label` to `out` — self-contained,
 * because a pinned version's callback runs from its parsed source (no closures over the file).
 */
const failingDagFile = (label: string, retries: number, out: string) => `
export default {
  id: 'pin',
  schedule: null,
  tasks: {
    a: {
      retries: ${retries},
      run: async () => { throw new Error('boom ${label}') },
      onFailure: async () => { const fs = await import('node:fs'); fs.appendFileSync(${JSON.stringify(out)}, '${label}\\n') },
    },
  },
}
`

async function parse(label: string, bundleVersion: string | null, extraTasks = ''): Promise<void> {
  await parseSource(dagFile(label, extraTasks), bundleVersion)
}

async function parseSource(source: string, bundleVersion: string | null): Promise<void> {
  await writeFile(join(dir, 'pin.js'), source)
  await runDagProcessor(db, {
    dagsDir: dir,
    bundle: { name: bundleVersion ? 'repo' : 'dags-folder', version: bundleVersion },
    bundleStatus: {
      name: 'repo', kind: 'git', location: 'https://example.com/dags.git', tracking: 'main', pinned_version: null,
      version: bundleVersion, refreshed_at: new Date(), error: null,
    },
  })
  await syncDagsFromDb(db)
}

const run = async (runId: string) => (await db.collection('dag_runs').findOne({ _id: new ObjectId(runId) }))!
const returned = async (runId: string) =>
  (await db.collection('xcoms').findOne({ dag_run_id: runId, task_id: 'a', key: 'label' }))?.value
async function runToEnd(runId: string, expected: 'success' | 'failed' = 'success'): Promise<void> {
  await advanceRun(db, runId)
  const state = await waitFor(async () => (await run(runId)).state, s => s === 'success' || s === 'failed', 15_000)
  expect(state).toBe(expected)
}
const tis = async (runId: string) => db.collection('task_instances').find({ dag_run_id: runId }).sort({ task_id: 1 }).toArray()

beforeAll(async () => {
  client = new MongoClient(MONGO_URL)
  await client.connect()
  db = client.db('airflow_test_pinning')
  process.env.MONGO_URL = MONGO_URL
  process.env.DB_NAME = 'airflow_test_pinning'
  process.env.ENCRYPTION_KEYS = 'a'.repeat(64)
  app = buildServer(db)
  await app.ready()
})
afterAll(async () => {
  stopDagProcessor()
  await app.close()
  process.env = savedEnv
  await db.dropDatabase()
  await client.close()
})
beforeEach(async () => {
  await db.dropDatabase()
  dir = await mkdtemp(join(tmpdir(), 'anode-pin-'))
  await writeFile(join(dir, 'package.json'), '{"type":"module"}')
  clearRegistry(); resetDagSync(); resetDagProcessor(); resetPinning(); resetBundleManager()
})

describe('run version pinning', () => {
  it('a run from a versioned bundle executes the version it was created with, until cleared onto the latest', async () => {
    await parse('v1', 'c1')
    const v1 = getDag('pin')!
    expect(v1).toMatchObject({ bundleName: 'repo', bundleVersion: 'c1' })
    const runId = await createRun(db, v1)
    expect(await run(runId)).toMatchObject({ dag_version: v1.version, bundle_name: 'repo', bundle_version: 'c1' })

    await parse('v2', 'c2')
    expect(getDag('pin')!.version).not.toBe(v1.version)
    expect((await getDagForRun(db, runId))!.version).toBe(v1.version)

    await runToEnd(runId)
    expect(await returned(runId)).toBe('v1')

    // The API shows the run's bundle version and the Dag's current one
    expect((await app.inject({ url: `/dag-runs/${runId}` })).json()).toMatchObject({ bundle_name: 'repo', bundle_version: 'c1' })
    expect((await app.inject({ url: '/dags/pin' })).json()).toMatchObject({ bundle_name: 'repo', bundle_version: 'c2' })

    // A plain clear re-runs the pinned version
    expect((await app.inject({ method: 'POST', url: `/dag-runs/${runId}/clear` })).statusCode).toBe(200)
    await waitFor(async () => (await run(runId)).state, s => s === 'success', 15_000)
    expect(await returned(runId)).toBe('v1')

    // run_on_latest_version moves the run to the current version
    const res = await app.inject({ method: 'POST', url: `/dag-runs/${runId}/clear`, payload: { run_on_latest_version: true } })
    expect(res.statusCode).toBe(200)
    expect(await run(runId)).toMatchObject({ dag_version: getDag('pin')!.version, bundle_version: 'c2' })
    await waitFor(async () => (await run(runId)).state, s => s === 'success', 15_000)
    expect(await waitFor(() => returned(runId), v => v === 'v2', 5_000)).toBe('v2')
  }, 60_000)

  it('run_on_latest_version is refused (409) when the current version has different tasks', async () => {
    await parse('v1', 'c1')
    const runId = await createRun(db, getDag('pin')!)
    await runToEnd(runId)
    await parse('v2', 'c2', `b: { dependsOn: ['a'], run: async () => 'b' },`)

    const res = await app.inject({ method: 'POST', url: `/dag-runs/${runId}/clear`, payload: { run_on_latest_version: true } })
    expect(res.statusCode).toBe(409)
    expect(res.json().error).toBe("the current version of 'pin' has different tasks (added: b) — trigger a new run instead")
    expect(await run(runId)).toMatchObject({ bundle_version: 'c1', state: 'success' })
  }, 60_000)

  it('a pinned run still runs a task the next version removed', async () => {
    // Against the latest version, the run-integrity check would mark b `removed` and skip it
    await parse('v1', 'c1', `b: { dependsOn: ['a'], run: async () => {} },`)
    const runId = await createRun(db, getDag('pin')!)
    await parse('v2', 'c2')
    await runToEnd(runId)
    expect((await tis(runId)).map(t => [t.task_id, t.state])).toEqual([['a', 'success'], ['b', 'success']])
    expect(await returned(runId)).toBe('v1')
  }, 60_000)

  it('a pinned run fires its own version\'s callbacks and keeps its retries when cleared', async () => {
    const out = join(dir, 'callbacks.txt')
    const fired = () => readFile(out, 'utf8').catch(() => '')
    await parseSource(failingDagFile('v1', 0, out), 'c1')
    const runId = await createRun(db, getDag('pin')!)
    await parseSource(failingDagFile('v2', 3, out), 'c2')

    await runToEnd(runId, 'failed')
    expect(await waitFor(fired, t => t !== '', 10_000)).toBe('v1\n')

    // Clear gives the try v1's retry budget (0), not v2's (3)
    const [before] = await tis(runId)
    expect((await app.inject({ method: 'POST', url: `/dag-runs/${runId}/clear` })).statusCode).toBe(200)
    const [after] = await tis(runId)
    expect(after.max_retries).toBe((before.try_number ?? 0) + (before.started_at ? 1 : 0))
  }, 60_000)

  it('the execution API gives a Kubernetes task pod its run\'s pinned code and version', async () => {
    await parse('v1', 'c1')
    const v1 = getDag('pin')!
    const runId = await createRun(db, v1)
    await parse('v2', 'c2')
    resetPinning()   // as in another API replica: nothing resolved in this process yet
    // The executor claimed the task and started the pod (the API serves only a running try)
    await db.collection('task_instances').updateOne({ dag_run_id: runId, task_id: 'a' }, { $set: { state: 'running', try_number: 1 } })

    const token = signTaskToken({ dagId: 'pin', runId, taskId: 'a', mapIndex: null, tryNumber: 1 })
    const res = await app.inject({ url: '/execution/v1/task', headers: { authorization: `Bearer ${token}` } })
    expect(res.statusCode).toBe(200)
    const src = res.json()
    expect(src).toMatchObject({ file: 'pin.js', version: v1.version })
    expect(src.run).toContain("'v1'")
  }, 60_000)

  it('run_on_latest_version with dry_run reports the tasks but leaves the run on its version', async () => {
    await parse('v1', 'c1')
    const v1 = getDag('pin')!
    const runId = await createRun(db, v1)
    await runToEnd(runId)
    await parse('v2', 'c2')

    const res = await app.inject({ method: 'POST', url: `/dag-runs/${runId}/clear`, payload: { run_on_latest_version: true, dry_run: true } })
    expect(res.statusCode).toBe(200)
    expect(res.json()).toMatchObject({ dry_run: true, cleared_count: 1 })
    expect(await run(runId)).toMatchObject({ dag_version: v1.version, bundle_version: 'c1', state: 'success' })
  }, 60_000)

  it('a run from the local Dag folder (unversioned) follows the latest parse', async () => {
    await parse('v1', null)
    const runId = await createRun(db, getDag('pin')!)
    expect(await run(runId)).toMatchObject({ bundle_name: 'dags-folder', bundle_version: null })
    await parse('v2', null)
    await runToEnd(runId)
    expect(await returned(runId)).toBe('v2')
  }, 60_000)

  it('falls back to the latest version when the pinned one is not stored', async () => {
    await parse('v1', 'c1')
    const runId = await createRun(db, getDag('pin')!)
    await parse('v2', 'c2')
    await db.collection('dag_versions').updateMany({}, { $unset: { data: '' } })   // e.g. written before pinning existed
    expect((await getDagForRun(db, runId))!.version).toBe(getDag('pin')!.version)
  }, 60_000)
})

describe('GET /dag-bundles', () => {
  it('reports the configured bundle before the processor ran, then what the processor last used', async () => {
    process.env.DAG_DIR = dir
    const before = await app.inject({ url: '/dag-bundles' })
    expect(before.statusCode).toBe(200)
    expect(before.json().items).toEqual([expect.objectContaining({ name: 'dags-folder', kind: 'local', location: dir, version: null })])

    await parse('v1', 'c7')
    const after = (await app.inject({ url: '/dag-bundles' })).json().items
    expect(after).toEqual([expect.objectContaining({ name: 'repo', kind: 'git', tracking: 'main', version: 'c7', error: null })])
    expect(after[0].parsed_at).toBeTruthy()
  }, 30_000)

  it('500 when the bundle is misconfigured', async () => {
    process.env.DAG_BUNDLE = 'git'
    delete process.env.DAG_BUNDLE_GIT_URL
    try {
      const res = await app.inject({ url: '/dag-bundles' })
      expect(res.statusCode).toBe(500)
      expect(res.json().error).toBe('Dag bundle misconfigured: DAG_BUNDLE=git needs DAG_BUNDLE_GIT_URL')
    } finally {
      delete process.env.DAG_BUNDLE
    }
  })
})
