/**
 * Cloud Storage for task logs (LOG_BACKEND=gcs): read and write whole objects (../gcs/storage.ts).
 *
 *   LOG_GCS_BUCKET   bucket (required)
 *   LOG_GCS_PREFIX   object prefix, default `task-logs`
 */
export { downloadObject, uploadObject } from '../gcs/storage.js'

export function gcsLogLocation(): { bucket: string; prefix: string } {
  const bucket = process.env.LOG_GCS_BUCKET?.trim()
  if (!bucket) throw new Error('LOG_BACKEND=gcs needs LOG_GCS_BUCKET')
  return { bucket, prefix: (process.env.LOG_GCS_PREFIX ?? 'task-logs').replace(/^\/+|\/+$/g, '') }
}
