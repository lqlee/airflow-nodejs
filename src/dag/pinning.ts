/**
 * Run version pinning (Airflow 3, versioned Dag bundles): a run created from a Git or Cloud Storage
 * bundle executes the Dag version it was created with — its tasks, task code, retries and callbacks —
 * even after the bundle moved on and the Dag was re-parsed. A run from the local Dag folder (no
 * bundle version) follows the latest parse, as before.
 *
 * The run records `dag_version`; the Dag processor keeps every version's serialized form in
 * dag_versions.data. Clearing a run with run_on_latest_version moves it to the current version.
 *
 * getDagForRun() resolves (and caches) the Dag for a run; getDagForTi() is the synchronous lookup for
 * code paths inside a run that was already resolved in this process.
 */
import { ObjectId, type Db } from 'mongodb'
import { getDag } from './registry.js'
import { hydrateDag } from './serialize.js'
import type { DagDefinition } from './types.js'
import type { DagVersionDoc } from './version.js'

interface RunRef { _id: ObjectId | string; dag_id: string; dag_version?: string | null; bundle_version?: string | null }

const MAX_RUNS = 2_000
const MAX_VERSIONS = 200
/** runId → its pinned Dag, or `dag: null` for a run that always follows the latest Dag (unversioned). */
const byRun = new Map<string, { dagId: string; dag: DagDefinition | null }>()
/** `${dagId}@${version}` → hydrated Dag. */
const byVersion = new Map<string, DagDefinition>()
const warned = new Set<string>()

function remember<V>(map: Map<string, V>, key: string, value: V, max: number): V {
  map.delete(key)
  map.set(key, value)
  if (map.size > max) map.delete(map.keys().next().value as string)
  return value
}

/** Whether this run executes a Dag version other than the one currently registered. */
export function isPinned(run: Pick<RunRef, 'dag_id' | 'dag_version' | 'bundle_version'>): boolean {
  return Boolean(run.bundle_version && run.dag_version && getDag(run.dag_id)?.version !== run.dag_version)
}

async function loadVersion(db: Db, dagId: string, version: string): Promise<DagDefinition | null> {
  const key = `${dagId}@${version}`
  const hit = byVersion.get(key)
  if (hit) return hit
  const doc = await db.collection<DagVersionDoc>('dag_versions').findOne(
    { dag_id: dagId, version }, { projection: { data: 1, fileloc: 1, bundle_name: 1, bundle_version: 1 } },
  )
  if (!doc?.data) return null
  const dag = hydrateDag(doc.data, doc.fileloc ?? null)
  dag.bundleName = doc.bundle_name ?? null
  dag.bundleVersion = doc.bundle_version ?? null
  return remember(byVersion, key, dag, MAX_VERSIONS)
}

/**
 * The Dag a run executes: its pinned version when it was created from a versioned bundle and the Dag
 * has changed since, otherwise the registered (latest) Dag. Accepts the run document or its id.
 */
export async function getDagForRun(db: Db, run: RunRef | string): Promise<DagDefinition | undefined> {
  const runId = typeof run === 'string' ? run : run._id.toString()
  const hit = byRun.get(runId)
  if (hit) return hit.dag ?? getDag(hit.dagId)
  const doc: RunRef | null = typeof run === 'string'
    ? (ObjectId.isValid(run)
      ? await db.collection<RunRef>('dag_runs').findOne({ _id: new ObjectId(run) }, { projection: { dag_id: 1, dag_version: 1, bundle_version: 1 } })
      : null)
    : run
  if (!doc) return undefined
  if (!isPinned(doc)) {
    // Unversioned runs always follow the latest; a versioned run on the current version is checked again
    // next time (the Dag may have changed by then)
    if (!doc.bundle_version) remember(byRun, runId, { dagId: doc.dag_id, dag: null }, MAX_RUNS)
    return getDag(doc.dag_id)
  }
  const pinned = await loadVersion(db, doc.dag_id, doc.dag_version!)
  if (!pinned) {
    const key = `${doc.dag_id}@${doc.dag_version}`
    if (!warned.has(key)) {
      warned.add(key)
      console.warn(`[pinning] Dag '${doc.dag_id}' version ${doc.dag_version} is not stored — run ${runId} uses the latest version`)
    }
    return getDag(doc.dag_id)
  }
  remember(byRun, runId, { dagId: doc.dag_id, dag: pinned }, MAX_RUNS)
  return pinned
}

/** Synchronous: the run's pinned Dag if this process resolved one, otherwise the registered Dag. */
export function getDagForTi(ti: { dag_run_id: string; dag_id: string }): DagDefinition | undefined {
  return byRun.get(ti.dag_run_id)?.dag ?? getDag(ti.dag_id)
}

/** Drop what is cached for a run (it was moved to another version). */
export function forgetRun(runId: string): void {
  byRun.delete(runId)
}

/** Clear every cache (tests). */
export function resetPinning(): void {
  byRun.clear()
  byVersion.clear()
  warned.clear()
}
