/**
 * Dag bundles (Airflow 3): where the Dag processor reads Dag files from.
 *
 *   DAG_BUNDLE=local (default)  the Dag folder, DAG_DIR (default ./dags). Not versioned: runs use the
 *                               latest parse of their Dag.
 *   DAG_BUNDLE=git              a Git repository (./git.ts). Versioned by commit.
 *   DAG_BUNDLE=gcs              a Cloud Storage prefix (./gcs.ts). Versioned by the objects' generations.
 *
 * A versioned bundle stamps its version on every Dag it parses and on every run created from it, and a
 * run keeps executing the Dag version it was created with even after the bundle moves on
 * (../pinning.ts) — as Airflow 3 does for versioned bundles.
 *
 *   DAG_BUNDLE_NAME                 name shown on Dags and runs (default: the kind, `dags-folder` for local)
 *   DAG_BUNDLE_CACHE_DIR            where remote bundles are checked out (default ./.dag-bundles)
 *   DAG_BUNDLE_REFRESH_INTERVAL_MS  how often a remote bundle is checked for a new version (default 60s)
 *
 * When a refresh fails (network, credentials) the last good checkout keeps being used — also after a
 * restart, from the cache directory — so an outage never makes Dags disappear.
 */
import { getDagsDir } from '../loader.js'
import { gitBundle } from './git.js'
import { gcsBundle } from './gcs.js'
import type { BundleKind, BundleSource } from './common.js'

export type { BundleKind, BundleSource } from './common.js'

export interface BundleCheckout { name: string; kind: BundleKind; dir: string; version: string | null }

/** What GET /dag-bundles reports (stored in the Dag processor's state row). */
export interface BundleStatus {
  name: string
  kind: BundleKind
  location: string
  tracking: string | null
  pinned_version: string | null
  version: string | null
  refreshed_at: Date | null
  error: string | null
}

const refreshIntervalMs = () => Number(process.env.DAG_BUNDLE_REFRESH_INTERVAL_MS ?? 60_000)

/** The Dag folder — read from DAG_DIR on every use, so it is never stale. */
function localBundle(name: string): BundleSource {
  return {
    kind: 'local', name, tracking: null, pinnedVersion: null,
    get location() { return getDagsDir() },
    fetch: async () => ({ dir: getDagsDir(), version: null }),
    cached: async () => ({ dir: getDagsDir(), version: null }),
  }
}

/** The bundle configured by the environment. Throws on an invalid configuration. */
export function bundleFromEnv(env: NodeJS.ProcessEnv = process.env): BundleSource {
  const kind = (env.DAG_BUNDLE ?? 'local').trim().toLowerCase()
  const name = env.DAG_BUNDLE_NAME?.trim()
  if (kind === 'local') return localBundle(name || 'dags-folder')
  if (kind === 'git') return gitBundle(name || 'git', env)
  if (kind === 'gcs') return gcsBundle(name || 'gcs', env)
  throw new Error(`DAG_BUNDLE must be local, git or gcs (got '${env.DAG_BUNDLE}')`)
}

/** Refreshes a bundle at most every DAG_BUNDLE_REFRESH_INTERVAL_MS and falls back to the last good copy. */
export class BundleManager {
  private last: BundleCheckout | null = null
  private lastTriedAt = 0
  private refreshedAt: Date | null = null
  private error: string | null = null

  constructor(readonly source: BundleSource, private readonly now: () => number = Date.now) {}

  async checkout(opts: { force?: boolean } = {}): Promise<BundleCheckout> {
    const throttled = this.source.kind !== 'local' && !opts.force && this.now() - this.lastTriedAt < refreshIntervalMs()
    if (this.last && throttled) return this.last
    this.lastTriedAt = this.now()
    const { kind, name } = this.source
    try {
      const got = await this.source.fetch()
      if (this.last?.version !== got.version && got.version) console.log(`[dag-bundle] ${name}: version ${got.version}`)
      this.last = { name, kind, ...got }
      this.refreshedAt = new Date(this.now())
      this.error = null
    } catch (err) {
      this.error = (err as Error).message
      this.last ??= await this.source.cached().then(c => (c ? { name, kind, ...c } : null)).catch(() => null)
      if (!this.last) throw new Error(`Dag bundle '${name}' could not be fetched and has no local copy: ${this.error}`)
      console.warn(`[dag-bundle] ${name}: refresh failed — still using version ${this.last.version}: ${this.error}`)
    }
    return this.last
  }

  status(): BundleStatus {
    const s = this.source
    return {
      name: s.name, kind: s.kind, location: s.location, tracking: s.tracking, pinned_version: s.pinnedVersion,
      version: this.last?.version ?? null, refreshed_at: this.refreshedAt, error: this.error,
    }
  }
}

let manager: BundleManager | null = null

/** The process's bundle (from the environment, created on first use). */
export function getBundleManager(): BundleManager {
  manager ??= new BundleManager(bundleFromEnv())
  return manager
}

/** Forget the bundle, so the next use reads the environment again (tests). */
export function resetBundleManager(): void {
  manager = null
}
