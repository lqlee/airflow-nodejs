/**
 * Cloud Storage Dag bundle (DAG_BUNDLE=gcs): every object under a prefix, downloaded into
 * DAG_BUNDLE_CACHE_DIR/<name>.
 *
 *   DAG_BUNDLE_GCS_URI   gs://bucket/prefix/ (required)
 *
 * The version is a hash of every object's name and generation, so any upload, change or delete makes
 * a new version; an unchanged prefix is not downloaded again. To pin, point the URI at an immutable
 * release prefix (gs://bucket/dags/releases/2026-11-26/) — runs are pinned to the version they started
 * with either way. Credentials: Application Default Credentials (workload identity on WCNP); the
 * service account needs storage.objects.list and storage.objects.get.
 */
import { createHash, randomBytes } from 'node:crypto'
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises'
import { dirname, join, normalize, sep } from 'node:path'
import { parseGsUri, listObjects, downloadBytes } from '../../gcs/storage.js'
import { bundleCacheDir, type BundleSource } from './common.js'

const MARKER = '.bundle-version'   // dot-file: ignored by Dag file listing and change detection
const MAX_FILES = 5_000

export function gcsBundle(name: string, env: NodeJS.ProcessEnv): BundleSource {
  const uri = env.DAG_BUNDLE_GCS_URI?.trim()
  if (!uri) throw new Error('DAG_BUNDLE=gcs needs DAG_BUNDLE_GCS_URI')
  const { bucket, prefix } = parseGsUri(uri)
  const dir = bundleCacheDir(name, env)
  const readMarker = () => readFile(join(dir, MARKER), 'utf8').then(v => v.trim() || null, () => null)

  return {
    kind: 'gcs',
    name,
    location: `gs://${bucket}/${prefix}`,
    tracking: null,
    pinnedVersion: null,
    async fetch() {
      const objects = (await listObjects(bucket, prefix)).filter(o => !o.name.endsWith('/'))
      if (objects.length > MAX_FILES) throw new Error(`gs://${bucket}/${prefix} holds ${objects.length} objects — more than ${MAX_FILES}`)
      const files = objects.map(o => ({ ...o, rel: normalize(o.name.slice(prefix.length)) }))
      const unsafe = files.find(f => f.rel.startsWith('..') || f.rel.startsWith(sep) || f.rel.split(sep).includes('..'))
      if (unsafe) throw new Error(`object name escapes the bundle folder: ${unsafe.name}`)
      const version = createHash('sha256')
        .update(files.map(f => `${f.rel}\t${f.generation}`).sort().join('\n'))
        .digest('hex').slice(0, 16)
      if (await readMarker() === version) return { dir, version }

      // Download next to the current copy, then swap — the processor never sees a half-written folder
      const tmp = `${dir}.tmp-${randomBytes(4).toString('hex')}`
      try {
        for (const f of files) {
          const body = await downloadBytes(bucket, f.name)
          if (body === null) throw new Error(`gs://${bucket}/${f.name} disappeared while downloading — will retry`)
          await mkdir(dirname(join(tmp, f.rel)), { recursive: true })
          await writeFile(join(tmp, f.rel), body)
        }
        await mkdir(tmp, { recursive: true })
        await writeFile(join(tmp, MARKER), version)
        const old = `${dir}.old-${randomBytes(4).toString('hex')}`
        await rename(dir, old).catch((err: NodeJS.ErrnoException) => { if (err.code !== 'ENOENT') throw err })
        await rename(tmp, dir)
        await rm(old, { recursive: true, force: true })
      } catch (err) {
        await rm(tmp, { recursive: true, force: true })
        throw err
      }
      return { dir, version }
    },
    async cached() {
      const version = await readMarker()
      return version ? { dir, version } : null
    },
  }
}
