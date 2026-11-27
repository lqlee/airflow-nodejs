/** Types and paths shared by the bundle sources. */
import { resolve, join } from 'node:path'

export type BundleKind = 'local' | 'git' | 'gcs'

/** A bundle source: fetches its latest (or pinned) version into a local directory. */
export interface BundleSource {
  kind: BundleKind
  name: string
  /** Where it comes from, without credentials (URL, gs:// URI or path). */
  location: string
  /** Branch / tag followed (git), or null. */
  tracking: string | null
  /** Version the bundle is pinned to by configuration, or null when it follows the latest. */
  pinnedVersion: string | null
  /** Bring the local copy to the version to use. */
  fetch(): Promise<{ dir: string; version: string | null }>
  /** The local copy left by an earlier fetch (used when fetching fails), or null. */
  cached(): Promise<{ dir: string; version: string | null } | null>
}

/** Local directory a remote bundle is checked out into (DAG_BUNDLE_CACHE_DIR/<name>). */
export function bundleCacheDir(name: string, env: NodeJS.ProcessEnv = process.env): string {
  if (!/^[\w.-]+$/.test(name)) throw new Error(`DAG_BUNDLE_NAME may only contain letters, digits, '.', '_' and '-' (got '${name}')`)
  return join(resolve(process.cwd(), env.DAG_BUNDLE_CACHE_DIR ?? '.dag-bundles'), name)
}
