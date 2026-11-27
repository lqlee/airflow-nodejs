/**
 * DAG_BUNDLE=gcs against an in-memory Cloud Storage behind fetch (the JSON API list and media download
 * calls gcs/storage.ts makes), and the BundleManager's throttling and fallback.
 */
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'
import { existsSync } from 'node:fs'
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { gcsBundle } from '../gcs.js'
import { BundleManager, bundleFromEnv, type BundleSource } from '../index.js'

/** bucket/name → { body, generation } */
const objects = new Map<string, { body: string; generation: number }>()
let generation = 1
let down = false
let downloads = 0

const put = (name: string, body: string) => objects.set(`bkt/${name}`, { body, generation: generation++ })

async function fakeGcs(input: string | URL | Request): Promise<Response> {
  if (down) return new Response('unavailable', { status: 503 })
  const url = new URL(String(input))
  const list = /^\/storage\/v1\/b\/([^/]+)\/o$/.exec(url.pathname)
  if (list) {
    const prefix = `${decodeURIComponent(list[1])}/${url.searchParams.get('prefix') ?? ''}`
    const items = [...objects].filter(([k]) => k.startsWith(prefix))
      .map(([k, o]) => ({ name: k.slice(k.indexOf('/') + 1), generation: String(o.generation), size: String(o.body.length) }))
    return Response.json({ items })
  }
  const media = /^\/storage\/v1\/b\/([^/]+)\/o\/(.+)$/.exec(url.pathname)
  if (media && url.searchParams.get('alt') === 'media') {
    downloads++
    const o = objects.get(`${decodeURIComponent(media[1])}/${decodeURIComponent(media[2])}`)
    return o ? new Response(o.body) : new Response('not found', { status: 404 })
  }
  return new Response('unexpected request', { status: 400 })
}

let cache: string
const env = (uri = 'gs://bkt/dags') => ({ DAG_BUNDLE_GCS_URI: uri, DAG_BUNDLE_CACHE_DIR: cache })

beforeEach(async () => {
  cache = await mkdtemp(join(tmpdir(), 'gcs-bundle-'))
  objects.clear()
  generation = 1
  down = false
  downloads = 0
  vi.stubGlobal('fetch', vi.fn(fakeGcs))
  vi.stubEnv('STORAGE_EMULATOR_HOST', 'http://fake-gcs')
})
afterEach(async () => {
  vi.unstubAllGlobals()
  vi.unstubAllEnvs()
  await rm(cache, { recursive: true, force: true })
})

describe('gcs Dag bundle', () => {
  it('downloads every object under the prefix; the version changes only when an object does', async () => {
    put('dags/a.js', 'A1')
    put('dags/sub/b.js', 'B1')
    put('other/x.js', 'not in the bundle')
    const bundle = gcsBundle('store', env())
    expect(bundle.location).toBe('gs://bkt/dags/')

    const v1 = await bundle.fetch()
    expect(v1.dir).toBe(join(cache, 'store'))
    expect(v1.version).toMatch(/^[0-9a-f]{16}$/)
    expect(await readFile(join(v1.dir, 'a.js'), 'utf8')).toBe('A1')
    expect(await readFile(join(v1.dir, 'sub', 'b.js'), 'utf8')).toBe('B1')
    expect(existsSync(join(v1.dir, 'x.js'))).toBe(false)

    // Unchanged: same version, nothing downloaded again
    downloads = 0
    expect((await bundle.fetch()).version).toBe(v1.version)
    expect(downloads).toBe(0)

    // Re-upload of one object → new version; a deleted object disappears from the checkout
    put('dags/a.js', 'A2')
    objects.delete('bkt/dags/sub/b.js')
    const v2 = await bundle.fetch()
    expect(v2.version).not.toBe(v1.version)
    expect(await readFile(join(v2.dir, 'a.js'), 'utf8')).toBe('A2')
    expect(existsSync(join(v2.dir, 'sub', 'b.js'))).toBe(false)
    // No temp or old folders are left next to the checkout
    expect((await readdir(cache)).sort()).toEqual(['store'])
  })

  it('cached() reports the downloaded version from disk (a new process)', async () => {
    put('dags/a.js', 'A1')
    expect(await gcsBundle('store', env()).cached()).toBeNull()
    const { version } = await gcsBundle('store', env()).fetch()
    expect(await gcsBundle('store', env()).cached()).toEqual({ dir: join(cache, 'store'), version })
  })

  it('keeps the previous checkout when a download fails part-way', async () => {
    put('dags/a.js', 'A1')
    const bundle = gcsBundle('store', env())
    const v1 = await bundle.fetch()
    put('dags/a.js', 'A2')
    put('dags/b.js', 'B')
    vi.stubGlobal('fetch', vi.fn(async (input: string) =>
      String(input).includes('b.js') ? new Response('boom', { status: 500 }) : fakeGcs(input)))
    await expect(bundle.fetch()).rejects.toThrow(/HTTP 500/)
    expect(await readFile(join(v1.dir, 'a.js'), 'utf8')).toBe('A1')
    expect(await bundle.cached()).toEqual(v1)
    expect((await readdir(cache)).sort()).toEqual(['store'])
  })

  it('rejects object names that would escape the checkout folder', async () => {
    put('dags/../evil.js', 'x')
    await expect(gcsBundle('store', env()).fetch()).rejects.toThrow(/escapes the bundle folder/)
  })

  it('needs a gs:// URI', () => {
    expect(() => gcsBundle('store', { DAG_BUNDLE_CACHE_DIR: cache })).toThrow('DAG_BUNDLE=gcs needs DAG_BUNDLE_GCS_URI')
    expect(() => gcsBundle('store', env('s3://bkt/dags'))).toThrow(/not a gs:\/\/ URI/)
  })
})

describe('bundleFromEnv', () => {
  it('defaults to the local Dag folder, which follows DAG_DIR and is not versioned', async () => {
    const local = bundleFromEnv({})
    expect(local).toMatchObject({ kind: 'local', name: 'dags-folder', pinnedVersion: null })
    vi.stubEnv('DAG_DIR', '/tmp/first')
    expect(await local.fetch()).toEqual({ dir: '/tmp/first', version: null })
    vi.stubEnv('DAG_DIR', '/tmp/second')
    expect(await local.fetch()).toEqual({ dir: '/tmp/second', version: null })
  })

  it('picks the kind and name, and rejects an unknown kind', () => {
    expect(bundleFromEnv({ DAG_BUNDLE: 'gcs', DAG_BUNDLE_NAME: 'prod-dags', ...env() })).toMatchObject({ kind: 'gcs', name: 'prod-dags' })
    expect(bundleFromEnv({ DAG_BUNDLE: 'GIT', DAG_BUNDLE_GIT_URL: 'https://example.com/r.git', DAG_BUNDLE_CACHE_DIR: cache }))
      .toMatchObject({ kind: 'git', name: 'git', tracking: 'main' })
    expect(() => bundleFromEnv({ DAG_BUNDLE: 's3' })).toThrow("DAG_BUNDLE must be local, git or gcs (got 's3')")
    expect(() => bundleFromEnv({ DAG_BUNDLE: 'gcs', DAG_BUNDLE_NAME: 'a/b', ...env() })).toThrow()
  })
})

describe('BundleManager', () => {
  function fakeSource(): BundleSource & { version: string; fail: boolean; fetches: number; hasCache: boolean } {
    const s = {
      kind: 'gcs' as const, name: 'fake', location: 'gs://x/', tracking: null, pinnedVersion: null,
      version: 'v1', fail: false, fetches: 0, hasCache: true,
      async fetch() {
        s.fetches++
        if (s.fail) throw new Error('network down')
        return { dir: '/bundle', version: s.version }
      },
      async cached() { return s.hasCache ? { dir: '/bundle', version: 'cached-v' } : null },
    }
    return s
  }

  it('refreshes at most every DAG_BUNDLE_REFRESH_INTERVAL_MS unless forced', async () => {
    vi.stubEnv('DAG_BUNDLE_REFRESH_INTERVAL_MS', '1000')
    let now = 10_000
    const src = fakeSource()
    const m = new BundleManager(src, () => now)
    expect(await m.checkout()).toEqual({ name: 'fake', kind: 'gcs', dir: '/bundle', version: 'v1' })
    src.version = 'v2'
    now += 500
    expect((await m.checkout()).version).toBe('v1')
    expect(src.fetches).toBe(1)
    expect((await m.checkout({ force: true })).version).toBe('v2')
    src.version = 'v3'
    now += 1000
    expect((await m.checkout()).version).toBe('v3')
    expect(m.status()).toMatchObject({ name: 'fake', kind: 'gcs', version: 'v3', refreshed_at: new Date(now), error: null })
  })

  it('never throttles the local Dag folder: a changed DAG_DIR is picked up at once', async () => {
    vi.stubEnv('DAG_BUNDLE_REFRESH_INTERVAL_MS', '60000')
    vi.stubEnv('DAG_DIR', '/tmp/first')
    const m = new BundleManager(bundleFromEnv({}))
    expect((await m.checkout()).dir).toBe('/tmp/first')
    vi.stubEnv('DAG_DIR', '/tmp/second')
    expect(await m.checkout()).toEqual({ name: 'dags-folder', kind: 'local', dir: '/tmp/second', version: null })
  })

  it('keeps the version in use when a refresh fails, and reports the error until one succeeds', async () => {
    const src = fakeSource()
    const m = new BundleManager(src)
    await m.checkout()
    src.fail = true
    src.version = 'v2'
    expect((await m.checkout({ force: true })).version).toBe('v1')   // not the on-disk cache: what is in use
    expect(m.status()).toMatchObject({ version: 'v1', error: 'network down' })
    src.fail = false
    expect((await m.checkout({ force: true })).version).toBe('v2')
    expect(m.status().error).toBeNull()
  })

  it('falls back to the on-disk copy at startup, and fails only when there is none', async () => {
    const src = fakeSource()
    src.fail = true
    expect((await new BundleManager(src).checkout()).version).toBe('cached-v')
    src.hasCache = false
    await expect(new BundleManager(src).checkout()).rejects.toThrow("Dag bundle 'fake' could not be fetched and has no local copy: network down")
  })
})
