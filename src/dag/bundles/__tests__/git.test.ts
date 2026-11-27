/**
 * DAG_BUNDLE=git against a real Git smart-HTTP server (`git http-backend` behind a local HTTP server).
 * The source repository is written with isomorphic-git; only the server needs the git binary, so the
 * suite is skipped where git-http-backend is not installed.
 */
import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest'
import fs, { existsSync } from 'node:fs'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { createServer, type Server } from 'node:http'
import { spawn, execFileSync } from 'node:child_process'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import git from 'isomorphic-git'
import { gitBundle, redactUrl } from '../git.js'
import { BundleManager, resetBundleManager } from '../index.js'
import { MongoClient, type Db } from 'mongodb'
import {
  maybeRunDagProcessor, resetDagProcessor, stopDagProcessor, SERIALIZED_DAGS, PROCESSOR_STATE,
  type SerializedDagDoc, type ProcessorStateDoc,
} from '../../processor.js'
import { redact, clearSecrets } from '../../../secrets/masker.js'

function findHttpBackend(): string | null {
  try {
    const p = join(execFileSync('git', ['--exec-path'], { encoding: 'utf8' }).trim(), 'git-http-backend')
    return existsSync(p) ? p : null
  } catch { return null }
}
const BACKEND = findHttpBackend()
if (!BACKEND) console.warn('[git bundle test] git-http-backend not found — skipping')

const TOKEN = 'ghp_test_token_1234567890'
let root: string        // GIT_PROJECT_ROOT
let repo: string        // root/dags (non-bare source repository)
let cache: string       // DAG_BUNDLE_CACHE_DIR
let server: Server
let baseUrl: string
let serverUp = true
const authSeen: string[] = []

/** Minimal CGI bridge to git http-backend; requires the token as basic-auth password. */
function startServer(): Promise<void> {
  server = createServer((req, res) => {
    const auth = req.headers.authorization ?? ''
    authSeen.push(auth)
    const [user, pass] = Buffer.from(auth.replace(/^Basic /, ''), 'base64').toString().split(':')
    if (!serverUp) { res.writeHead(503).end('down'); return }
    if (pass !== TOKEN) { res.writeHead(401, { 'www-authenticate': 'Basic realm="git"' }).end(); return }
    const url = new URL(req.url!, 'http://localhost')
    const child = spawn(BACKEND!, [], {
      env: {
        GIT_PROJECT_ROOT: root, GIT_HTTP_EXPORT_ALL: '1', PATH_INFO: url.pathname, QUERY_STRING: url.search.slice(1),
        REQUEST_METHOD: req.method!, CONTENT_TYPE: req.headers['content-type'] ?? '', REMOTE_USER: user,
        GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', PATH: process.env.PATH,
        ...(req.headers['content-length'] ? { CONTENT_LENGTH: req.headers['content-length'] } : {}),
      },
    })
    req.pipe(child.stdin)
    const chunks: Buffer[] = []
    child.stdout.on('data', (c: Buffer) => chunks.push(c))
    child.on('close', () => {
      const out = Buffer.concat(chunks)
      const split = out.indexOf('\r\n\r\n')
      const head = out.subarray(0, split).toString().split('\r\n')
      const headers: Record<string, string> = {}
      let status = 200
      for (const line of head) {
        const i = line.indexOf(':')
        const [k, v] = [line.slice(0, i).trim(), line.slice(i + 1).trim()]
        if (k.toLowerCase() === 'status') status = Number(v.split(' ')[0])
        else headers[k] = v
      }
      res.writeHead(status, headers).end(out.subarray(split + 4))
    })
  })
  return new Promise(resolve => server.listen(0, '127.0.0.1', () => {
    baseUrl = `http://127.0.0.1:${(server.address() as { port: number }).port}`
    resolve()
  }))
}

const author = { name: 'test', email: 'test@example.com' }
async function commit(files: Record<string, string>, message: string): Promise<string> {
  for (const [path, body] of Object.entries(files)) {
    await mkdir(join(repo, path, '..'), { recursive: true })
    await writeFile(join(repo, path), body)
    await git.add({ fs, dir: repo, filepath: path })
  }
  return git.commit({ fs, dir: repo, message, author })
}

const env = (extra: Record<string, string> = {}): NodeJS.ProcessEnv => ({
  DAG_BUNDLE_GIT_URL: `${baseUrl}/dags`, DAG_BUNDLE_GIT_TOKEN: TOKEN, DAG_BUNDLE_CACHE_DIR: cache, ...extra,
})

describe.skipIf(!BACKEND)('git Dag bundle', () => {
  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), 'git-bundle-src-'))
    await startServer()
  })
  afterAll(async () => {
    await new Promise(r => server.close(r))
    await rm(root, { recursive: true, force: true })
  })
  beforeEach(async () => {
    repo = join(root, 'dags')
    await rm(repo, { recursive: true, force: true })
    await mkdir(repo, { recursive: true })
    await git.init({ fs, dir: repo, defaultBranch: 'main' })
    cache = await mkdtemp(join(tmpdir(), 'git-bundle-cache-'))
    serverUp = true
    authSeen.length = 0
  })

  it('checks out the newest commit of the branch, and a new commit makes a new version', async () => {
    const c1 = await commit({ 'dags/a.js': 'v1' }, 'first')
    const bundle = gitBundle('repo', env({ DAG_BUNDLE_GIT_SUBDIR: 'dags' }))
    const first = await bundle.fetch()
    expect(first).toEqual({ dir: join(cache, 'repo', 'dags'), version: c1 })
    expect(await readFile(join(first.dir, 'a.js'), 'utf8')).toBe('v1')

    const c2 = await commit({ 'dags/a.js': 'v2', 'dags/b.js': 'new' }, 'second')
    const second = await bundle.fetch()
    expect(second.version).toBe(c2)
    expect(await readFile(join(second.dir, 'a.js'), 'utf8')).toBe('v2')
    expect(await readFile(join(second.dir, 'b.js'), 'utf8')).toBe('new')

    // The token went as basic auth with the default user name
    expect(authSeen.some(a => Buffer.from(a.slice(6), 'base64').toString() === `x-access-token:${TOKEN}`)).toBe(true)
  }, 30_000)

  it('pins to an older commit even after a shallow fetch of the branch', async () => {
    const c1 = await commit({ 'a.js': 'v1' }, 'first')
    await commit({ 'a.js': 'v2' }, 'second')
    await gitBundle('repo', env()).fetch()   // shallow: only the newest commit

    const pinned = gitBundle('repo', env({ DAG_BUNDLE_GIT_VERSION: c1 }))
    expect(pinned.pinnedVersion).toBe(c1)
    const got = await pinned.fetch()
    expect(got.version).toBe(c1)
    expect(await readFile(join(got.dir, 'a.js'), 'utf8')).toBe('v1')

    // Stays there when the branch moves on
    await commit({ 'a.js': 'v3' }, 'third')
    expect((await pinned.fetch()).version).toBe(c1)
    expect(await readFile(join(got.dir, 'a.js'), 'utf8')).toBe('v1')
  }, 30_000)

  it('rejects a pin that is not in the history of the ref', async () => {
    await commit({ 'a.js': 'v1' }, 'first')
    const bundle = gitBundle('repo', env({ DAG_BUNDLE_GIT_VERSION: 'a'.repeat(40) }))
    await expect(bundle.fetch()).rejects.toThrow(`commit ${'a'.repeat(40)} is not in the history of 'main'`)
  }, 30_000)

  it('follows a tag', async () => {
    const c1 = await commit({ 'a.js': 'v1' }, 'first')
    await git.tag({ fs, dir: repo, ref: 'release-1' })
    await commit({ 'a.js': 'v2' }, 'second')
    const got = await gitBundle('repo', env({ DAG_BUNDLE_GIT_REF: 'release-1' })).fetch()
    expect(got.version).toBe(c1)
    expect(await readFile(join(got.dir, 'a.js'), 'utf8')).toBe('v1')
  }, 30_000)

  it('keeps the last good checkout while the server is down — also from a new process', async () => {
    const c1 = await commit({ 'a.js': 'v1' }, 'first')
    await new BundleManager(gitBundle('repo', env())).checkout()

    serverUp = false
    const restarted = new BundleManager(gitBundle('repo', env()))   // nothing in memory
    const got = await restarted.checkout()
    expect(got).toMatchObject({ name: 'repo', kind: 'git', version: c1 })
    expect(await readFile(join(got.dir, 'a.js'), 'utf8')).toBe('v1')
    expect(restarted.status()).toMatchObject({ version: c1, refreshed_at: null, error: expect.stringMatching(/503/) })
  }, 30_000)

  it('fails without a token the server accepts, and the error has no local copy to fall back to', async () => {
    await commit({ 'a.js': 'v1' }, 'first')
    const manager = new BundleManager(gitBundle('repo', env({ DAG_BUNDLE_GIT_TOKEN: 'wrong' })))
    await expect(manager.checkout()).rejects.toThrow(/Dag bundle 'repo' could not be fetched and has no local copy/)
  }, 30_000)

  describe('read by the Dag processor (DAG_BUNDLE=git)', () => {
    const MONGO_URL = process.env.MONGO_URL ?? 'mongodb://localhost:27017'
    const savedEnv = { ...process.env }
    let client: MongoClient
    let db: Db
    const DAG = `export default { id: 'git_dag', schedule: null, tasks: { t: { run: async () => 1 } } }\n`
    const serialized = () => db.collection<SerializedDagDoc>(SERIALIZED_DAGS).findOne({ dag_id: 'git_dag' })

    beforeAll(async () => {
      client = new MongoClient(MONGO_URL)
      await client.connect()
      db = client.db('airflow_test_git_bundle')
    })
    afterAll(async () => {
      stopDagProcessor()
      process.env = savedEnv
      await db.dropDatabase()
      await client.close()
    })
    beforeEach(async () => {
      await db.dropDatabase()
      Object.assign(process.env, env({ DAG_BUNDLE_GIT_SUBDIR: 'dags' }), {
        DAG_BUNDLE: 'git', DAG_BUNDLE_NAME: 'repo', DAG_BUNDLE_REFRESH_INTERVAL_MS: '0', DAG_REPARSE_INTERVAL_MS: '3600000',
        MONGO_URL, ENCRYPTION_KEYS: 'a'.repeat(64),
      })
      resetBundleManager(); resetDagProcessor()
    })

    it('stamps the commit on the Dags, reports it, and re-parses when a new commit arrives', async () => {
      const c1 = await commit({ 'dags/package.json': '{"type":"module"}', 'dags/git_dag.js': DAG }, 'first')
      expect(await maybeRunDagProcessor(db, { force: true })).toMatchObject({ changed: ['git_dag'], errors: [] })
      expect(await serialized()).toMatchObject({ bundle_name: 'repo', bundle_version: c1, fileloc: join(cache, 'repo', 'dags', 'git_dag.js') })
      const state = await db.collection<ProcessorStateDoc>(PROCESSOR_STATE).findOne({ _id: 'state' })
      expect(state?.bundle).toMatchObject({ name: 'repo', kind: 'git', location: `${baseUrl}/dags#dags`, tracking: 'main', version: c1, error: null })

      // Same commit: nothing to parse
      expect(await maybeRunDagProcessor(db)).toBeNull()

      // A commit that does not touch the Dag file is still a new bundle version
      const c2 = await commit({ 'README.md': 'docs' }, 'second')
      expect(await maybeRunDagProcessor(db)).not.toBeNull()
      expect(await serialized()).toMatchObject({ bundle_version: c2 })
    }, 60_000)
  })
})

describe('git Dag bundle configuration', () => {
  const cfg = (extra: Record<string, string>) => ({ DAG_BUNDLE_GIT_URL: 'https://example.com/r.git', DAG_BUNDLE_CACHE_DIR: tmpdir(), ...extra })

  it('requires a URL, a full commit sha and a subdir inside the repository', () => {
    expect(() => gitBundle('r', {})).toThrow('DAG_BUNDLE=git needs DAG_BUNDLE_GIT_URL')
    expect(() => gitBundle('r', cfg({ DAG_BUNDLE_GIT_VERSION: 'abc123' }))).toThrow(/full 40-character commit sha/)
    expect(() => gitBundle('r', cfg({ DAG_BUNDLE_GIT_SUBDIR: '../etc' }))).toThrow(/folder inside the repository/)
    expect(() => gitBundle('r', cfg({ DAG_BUNDLE_GIT_SUBDIR: '/etc' }))).toThrow(/folder inside the repository/)
    expect(() => gitBundle('../x', cfg({}))).toThrow()
  })

  it('masks the token in logs', () => {
    clearSecrets()
    gitBundle('r', cfg({ DAG_BUNDLE_GIT_TOKEN: 'ghp_secret_value_42' }))
    expect(redact('fetch failed with ghp_secret_value_42')).not.toContain('ghp_secret_value_42')
    clearSecrets()
  })

  it('reports the location without credentials', () => {
    const b = gitBundle('r', cfg({ DAG_BUNDLE_GIT_URL: 'https://user:secret@example.com/r.git', DAG_BUNDLE_GIT_SUBDIR: 'dags', DAG_BUNDLE_GIT_REF: 'prod' }))
    expect(b.location).toBe('https://example.com/r.git#dags')
    expect(b.tracking).toBe('prod')
    expect(redactUrl('not a url //tok@host/x')).toBe('not a url //host/x')
  })
})
