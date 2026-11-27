/**
 * Git Dag bundle (DAG_BUNDLE=git): a repository checked out into DAG_BUNDLE_CACHE_DIR/<name>, using a
 * pure-JavaScript Git client over HTTPS — the image needs no git binary.
 *
 *   DAG_BUNDLE_GIT_URL       https URL of the repository (required)
 *   DAG_BUNDLE_GIT_REF       branch or tag to follow (default main)
 *   DAG_BUNDLE_GIT_VERSION   commit to pin to (full 40-char sha); the bundle stays there until changed
 *   DAG_BUNDLE_GIT_SUBDIR    folder of the repository holding the Dag files (default: the root)
 *   DAG_BUNDLE_GIT_TOKEN     access token (GitHub: a PAT or app token), sent as HTTP basic auth
 *   DAG_BUNDLE_GIT_USERNAME  user name sent with the token (default x-access-token)
 *
 * Following a ref fetches only its newest commit (depth 1). Pinning fetches the ref's history once to
 * find the commit, then never touches the network again while the commit is in the local copy.
 */
import fs from 'node:fs'
import { mkdir, stat } from 'node:fs/promises'
import { join, normalize, isAbsolute } from 'node:path'
import git from 'isomorphic-git'
import http from 'isomorphic-git/http/node'
import { registerSecret } from '../../secrets/masker.js'
import { bundleCacheDir, type BundleSource } from './common.js'

const BRANCH = 'refs/heads/dag-bundle'   // local branch the checkout sits on
const SHA = /^[0-9a-f]{40}$/
// What `git fetch --unshallow` sends: without a deepen, a shallow copy would stay cut off at its boundary
const UNSHALLOW = 0x7fffffff

/** The URL without user:password, for logs and the API. */
export function redactUrl(url: string): string {
  try {
    const u = new URL(url)
    u.username = ''
    u.password = ''
    return u.href
  } catch {
    return url.replace(/\/\/[^@/]*@/, '//')
  }
}

export function gitBundle(name: string, env: NodeJS.ProcessEnv): BundleSource {
  const url = env.DAG_BUNDLE_GIT_URL?.trim() ?? ''
  if (!url) throw new Error('DAG_BUNDLE=git needs DAG_BUNDLE_GIT_URL')
  const ref = env.DAG_BUNDLE_GIT_REF?.trim() || 'main'
  const pinned = env.DAG_BUNDLE_GIT_VERSION?.trim().toLowerCase() || null
  if (pinned && !SHA.test(pinned)) throw new Error(`DAG_BUNDLE_GIT_VERSION must be a full 40-character commit sha (got '${pinned}')`)
  const subdir = normalize(env.DAG_BUNDLE_GIT_SUBDIR?.trim() || '.')
  if (isAbsolute(subdir) || subdir.startsWith('..')) throw new Error(`DAG_BUNDLE_GIT_SUBDIR must be a folder inside the repository (got '${subdir}')`)
  const token = env.DAG_BUNDLE_GIT_TOKEN || null
  if (token) registerSecret(token)
  const username = env.DAG_BUNDLE_GIT_USERNAME || 'x-access-token'
  const dir = bundleCacheDir(name, env)
  const onAuth = token ? () => ({ username, password: token }) : undefined

  const hasCommit = (oid: string) => git.readCommit({ fs, dir, oid }).then(() => true, () => false)
  const fetchRef = (depth: number) =>
    git.fetch({ fs, http, dir, remote: 'origin', ref, singleBranch: true, tags: false, depth, onAuth })

  async function ensureRepo(): Promise<void> {
    const exists = await stat(join(dir, '.git')).then(() => true, () => false)
    if (!exists) {
      await mkdir(dir, { recursive: true })
      await git.init({ fs, dir })
    }
    await git.addRemote({ fs, dir, remote: 'origin', url, force: true })   // the URL may have changed
  }

  /** Put the working tree on `oid` (via a local branch, so HEAD is never detached). */
  async function checkoutCommit(oid: string): Promise<{ dir: string; version: string }> {
    await git.writeRef({ fs, dir, ref: BRANCH, value: oid, force: true })
    await git.checkout({ fs, dir, ref: 'dag-bundle', force: true })
    return { dir: join(dir, subdir), version: oid }
  }

  return {
    kind: 'git',
    name,
    location: `${redactUrl(url)}${subdir === '.' ? '' : `#${subdir}`}`,
    tracking: ref,
    pinnedVersion: pinned,
    async fetch() {
      await ensureRepo()
      if (pinned) {
        if (!(await hasCommit(pinned))) {
          await fetchRef(UNSHALLOW)   // whole history of the ref, to reach an older commit
          if (!(await hasCommit(pinned))) throw new Error(`commit ${pinned} is not in the history of '${ref}'`)
        }
        return checkoutCommit(pinned)
      }
      const res = await fetchRef(1)
      if (!res.fetchHead) throw new Error(`ref '${ref}' not found in ${redactUrl(url)}`)
      return checkoutCommit(res.fetchHead)
    },
    async cached() {
      const oid = await git.resolveRef({ fs, dir, ref: BRANCH }).catch(() => null)
      return oid ? { dir: join(dir, subdir), version: oid } : null
    },
  }
}
