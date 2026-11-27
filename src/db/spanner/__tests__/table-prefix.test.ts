/**
 * SPANNER_TABLE_PREFIX on the emulator: the schema is created under the prefix and every read and
 * write goes to the prefixed tables — an application's unprefixed table of the same name is untouched.
 * Run with SPANNER_EMULATOR_HOST=localhost:9010 (skipped otherwise).
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest'
import { Spanner, type Database } from '@google-cloud/spanner'
import { SpannerClient } from '../connect.js'
import { readSpannerConfig } from '../db.js'

const HAVE_EMULATOR = Boolean(process.env.SPANNER_EMULATOR_HOST)
const PREFIX = `pfx${process.pid}_`

describe.skipIf(!HAVE_EMULATOR)('SPANNER_TABLE_PREFIX (emulator)', () => {
  const saved = { prefix: process.env.SPANNER_TABLE_PREFIX, ddl: process.env.SPANNER_AUTO_DDL }
  let client: SpannerClient
  let raw: Spanner
  let database: Database
  const rows = async (sql: string) => ((await database.run({ sql, json: true })) as unknown as [Array<Record<string, unknown>>])[0]

  beforeAll(async () => {
    process.env.SPANNER_TABLE_PREFIX = PREFIX
    process.env.SPANNER_AUTO_DDL = 'true'
    client = await new SpannerClient().connect()
    const cfg = readSpannerConfig(process.env)
    raw = new Spanner({ projectId: cfg.projectId })
    database = raw.instance(cfg.instanceId).database(cfg.databaseId)
  }, 180_000)
  afterAll(async () => {
    await client.close()
    await raw.close()
    process.env.SPANNER_TABLE_PREFIX = saved.prefix ?? ''
    if (saved.prefix === undefined) delete process.env.SPANNER_TABLE_PREFIX
    if (saved.ddl === undefined) delete process.env.SPANNER_AUTO_DDL; else process.env.SPANNER_AUTO_DDL = saved.ddl
  })

  it('creates the prefixed tables and indexes, and reads and writes go there', async () => {
    const tables = (await rows(`SELECT table_name FROM information_schema.tables WHERE table_name LIKE '${PREFIX}%'`)).map(r => r.table_name)
    expect(tables).toEqual(expect.arrayContaining([`${PREFIX}dag_runs`, `${PREFIX}task_instances`, `${PREFIX}serialized_dags`]))
    const indexes = (await rows(`SELECT index_name FROM information_schema.indexes WHERE table_name = '${PREFIX}dag_runs' AND index_type = 'INDEX'`)).map(r => r.index_name)
    expect(indexes).toContain(`${PREFIX}dag_runs_dag_id_logical_date_uq`)

    const db = client.db('prefix_test')
    const { insertedId } = await db.collection('dag_runs').insertOne({ dag_id: 'pfx_dag', state: 'queued', created_at: new Date() })
    expect(await db.collection('dag_runs').findOne({ _id: insertedId })).toMatchObject({ dag_id: 'pfx_dag' })
    expect(await rows(`SELECT dag_id FROM ${PREFIX}dag_runs WHERE ns = 'prefix_test'`)).toEqual([{ dag_id: 'pfx_dag' }])

    await db.dropDatabase()
    expect(await rows(`SELECT dag_id FROM ${PREFIX}dag_runs WHERE ns = 'prefix_test'`)).toEqual([])
  }, 180_000)

  it('does not touch another application\'s table of the same (unprefixed) name', async () => {
    // The unprefixed layout, as another application (or an unprefixed deployment) would have it
    delete process.env.SPANNER_TABLE_PREFIX
    const other = await new SpannerClient().connect()
    process.env.SPANNER_TABLE_PREFIX = PREFIX
    try {
      const theirs = other.db('shared_ns')
      await theirs.collection('dag_runs').insertOne({ dag_id: 'their_dag', state: 'running', created_at: new Date() })

      const ours = client.db('shared_ns')
      expect(await ours.collection('dag_runs').find({}).toArray()).toEqual([])   // not visible through the prefix
      await ours.collection('dag_runs').insertOne({ dag_id: 'our_dag', state: 'queued', created_at: new Date() })
      await ours.dropDatabase()

      expect((await theirs.collection('dag_runs').find({}).toArray()).map(d => d.dag_id)).toEqual(['their_dag'])
      await theirs.dropDatabase()
    } finally {
      await other.close()
    }
  }, 180_000)
})
