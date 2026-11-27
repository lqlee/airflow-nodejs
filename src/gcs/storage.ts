/**
 * Cloud Storage over the JSON API, for the control plane's own buckets (task logs, Dag bundles).
 * Operators use their connection's credentials instead (providers/builtin/google.ts).
 *
 * Credentials: Application Default Credentials (workload identity on WCNP, or
 * GOOGLE_APPLICATION_CREDENTIALS). STORAGE_EMULATOR_HOST points at an emulator (no credentials sent).
 */
import { GoogleAuth } from 'google-auth-library'

let auth: GoogleAuth | null = null

const base = () => process.env.STORAGE_EMULATOR_HOST?.replace(/\/+$/, '') ?? 'https://storage.googleapis.com'
const objectUrl = (bucket: string, name: string) => `${base()}/storage/v1/b/${encodeURIComponent(bucket)}/o/${encodeURIComponent(name)}`

/** `gs://bucket/some/prefix/` → { bucket, prefix: 'some/prefix/' } (prefix '' or ending in '/'). */
export function parseGsUri(uri: string): { bucket: string; prefix: string } {
  const m = /^gs:\/\/([^/]+)\/?(.*)$/.exec(uri.trim())
  if (!m) throw new Error(`not a gs:// URI: '${uri}'`)
  const prefix = m[2].replace(/^\/+/, '')
  return { bucket: m[1], prefix: prefix && !prefix.endsWith('/') ? `${prefix}/` : prefix }
}

async function request(url: string, init: RequestInit = {}): Promise<Response> {
  const headers = new Headers(init.headers)
  if (!process.env.STORAGE_EMULATOR_HOST) {
    auth ??= new GoogleAuth({ scopes: ['https://www.googleapis.com/auth/devstorage.read_write'] })
    headers.set('authorization', `Bearer ${await auth.getAccessToken()}`)
  }
  return fetch(url, { ...init, headers, signal: init.signal ?? AbortSignal.timeout(30_000) })
}

async function failure(res: Response, what: string): Promise<Error> {
  const body = (await res.text().catch(() => '')).slice(0, 300)
  return new Error(`${what}: HTTP ${res.status}${body ? ` — ${body}` : ''}`)
}

/** Object contents as text, or null when it does not exist. */
export async function downloadObject(bucket: string, name: string): Promise<string | null> {
  const bytes = await downloadBytes(bucket, name)
  return bytes === null ? null : bytes.toString('utf8')
}

/** Object contents, or null when it does not exist. */
export async function downloadBytes(bucket: string, name: string): Promise<Buffer | null> {
  const res = await request(`${objectUrl(bucket, name)}?alt=media`)
  if (res.status === 404) return null
  if (!res.ok) throw await failure(res, `read gs://${bucket}/${name}`)
  return Buffer.from(await res.arrayBuffer())
}

export async function uploadObject(bucket: string, name: string, body: string, contentType = 'application/x-ndjson'): Promise<void> {
  const url = new URL(`${base()}/upload/storage/v1/b/${encodeURIComponent(bucket)}/o`)
  url.searchParams.set('uploadType', 'media')
  url.searchParams.set('name', name)
  const res = await request(url.href, { method: 'POST', headers: { 'content-type': contentType }, body })
  if (!res.ok) throw await failure(res, `write gs://${bucket}/${name}`)
}

export interface ObjectInfo { name: string; generation: string; size: number }

/** Every object under `prefix` (all pages), with the generation that identifies its current content. */
export async function listObjects(bucket: string, prefix: string): Promise<ObjectInfo[]> {
  const out: ObjectInfo[] = []
  let pageToken: string | undefined
  do {
    const url = new URL(`${base()}/storage/v1/b/${encodeURIComponent(bucket)}/o`)
    if (prefix) url.searchParams.set('prefix', prefix)
    if (pageToken) url.searchParams.set('pageToken', pageToken)
    url.searchParams.set('fields', 'items(name,generation,size),nextPageToken')
    const res = await request(url.href)
    if (!res.ok) throw await failure(res, `list gs://${bucket}/${prefix}`)
    const page = await res.json() as { items?: Array<{ name: string; generation?: string; size?: string }>; nextPageToken?: string }
    for (const i of page.items ?? []) out.push({ name: i.name, generation: String(i.generation ?? ''), size: Number(i.size ?? 0) })
    pageToken = page.nextPageToken
  } while (pageToken)
  return out
}
