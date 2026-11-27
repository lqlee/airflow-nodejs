/**
 * A Kubernetes task pod takes its run function from the Dag file in the image only when the file is the
 * Dag version the run executes; otherwise (a pinned run, no file) from the source the API sent.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { resolveRunFn } from '../worker-source.js'
import { hashDagSource } from '../../dag/version.js'

const FILE = `
const where = () => 'file'   // a closure only the file has
export default { id: 'img', schedule: null, tasks: { t: { run: async () => where() } } }
`
const SENT = `async () => 'sent source'`
let dir: string
const task = () => ({ dagId: 'img', taskId: 't', dagsDir: dir })

beforeAll(async () => {
  dir = await mkdtemp(join(tmpdir(), 'worker-source-'))
  await writeFile(join(dir, 'package.json'), '{"type":"module"}')
  await writeFile(join(dir, 'img.js'), FILE)
})
afterAll(async () => { await rm(dir, { recursive: true, force: true }) })

describe('resolveRunFn', () => {
  it('uses the image\'s file when it is the run\'s version', async () => {
    const run = await resolveRunFn({ file: 'img.js', version: hashDagSource(FILE), run: SENT }, task())
    expect(await run({})).toBe('file')
  })

  it('uses the sent source when the image holds another version (a pinned run)', async () => {
    const run = await resolveRunFn({ file: 'img.js', version: 'older0versio', run: SENT }, task())
    expect(await run({})).toBe('sent source')
  })

  it('uses the file when the API sends no version (an older control plane)', async () => {
    const run = await resolveRunFn({ file: 'img.js', run: SENT }, task())
    expect(await run({})).toBe('file')
  })

  it('uses the sent source when the image has no such file, or the file has another Dag', async () => {
    expect(await (await resolveRunFn({ file: 'missing.js', version: null, run: SENT }, task()))({})).toBe('sent source')
    expect(await (await resolveRunFn({ file: 'img.js', version: null, run: SENT }, { ...task(), dagId: 'other' }))({})).toBe('sent source')
  })
})
