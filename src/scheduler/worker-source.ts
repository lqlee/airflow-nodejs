/**
 * How a Kubernetes task pod (worker-cli.ts) gets its task's run function: from the Dag file in the
 * image when it is there and is the version the run executes — so closures over the file's imports
 * work — otherwise from the run-function source the execution API sent (task.source). A run can be
 * pinned to an older Dag version than the image holds (dag/pinning.ts).
 */
import { existsSync } from 'node:fs'
import { resolve } from 'node:path'
import { parseDagFile } from '../dag/loader.js'

export type RunFn = (ctx: unknown) => Promise<unknown>

/** What the execution API's task.source operation returns. */
export interface TaskSource { file: string | null; version?: string | null; run: string }

export async function resolveRunFn(
  source: TaskSource,
  task: { dagId: string; taskId: string; dagsDir: string },
): Promise<RunFn> {
  const filePath = source.file ? resolve(task.dagsDir, source.file) : null
  if (filePath && existsSync(filePath)) {
    try {
      const { dag, version } = await parseDagFile(filePath)
      const sameVersion = !source.version || source.version === version
      const run = dag.id === task.dagId && sameVersion ? dag.tasks[task.taskId]?.run : undefined
      if (run) return run as RunFn
    } catch (err) {
      console.warn(`[worker-cli] cannot import ${source.file}: ${(err as Error).message} — using the parsed source`)
    }
  }
  return new Function(`return (${source.run})`)() as RunFn   // eslint-disable-line no-new-func
}
