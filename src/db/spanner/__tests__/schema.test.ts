import { describe, it, expect } from 'vitest'
import { buildDdl, buildAddColumnDdl, prefixedSchemas, readTablePrefix, SCHEMA_BY_COLLECTION } from '../schema.js'
import { readSpannerConfig } from '../db.js'

const ddl = buildDdl()

describe('Spanner DDL', () => {
  it('declares the dag_runs (dag_id, logical_date) constraint as UNIQUE NULL_FILTERED', () => {
    expect(ddl).toContain('CREATE UNIQUE NULL_FILTERED INDEX dag_runs_dag_id_logical_date_uq ON dag_runs(ns, dag_id, logical_date)')
  })

  it('keeps NULLs in the other unique indexes (NULL map_index must still be unique per task)', () => {
    expect(ddl).toContain('CREATE UNIQUE INDEX task_instances_dag_run_id_task_id_map_index_uq ON task_instances(ns, dag_run_id, task_id, map_index)')
  })

  it('has tables for the liveness registry and the leader lease — a table with no promoted columns is still valid', () => {
    expect(SCHEMA_BY_COLLECTION.has('scheduler_instances')).toBe(true)
    const lease = ddl.find(s => s.startsWith('CREATE TABLE scheduler_leases '))!
    expect(lease).toBe('CREATE TABLE scheduler_leases (\n  ns STRING(128) NOT NULL,\n  id STRING(64) NOT NULL,\n  doc STRING(MAX) NOT NULL\n) PRIMARY KEY (ns, id)')
  })

  it('every index name is unique and every index targets a declared table', () => {
    const tables = new Set(ddl.map(s => /^CREATE TABLE (\w+)/.exec(s)?.[1]).filter(Boolean))
    const indexes = ddl.map(s => /INDEX (\w+) ON (\w+)\(/.exec(s)).filter(Boolean) as RegExpExecArray[]
    expect(new Set(indexes.map(m => m[1])).size).toBe(indexes.length)
    for (const m of indexes) expect(tables.has(m[2]), m[0]).toBe(true)
  })
})

describe('promoted columns added after a table exists', () => {
  it('adds only the missing columns of existing tables (new tables come from CREATE TABLE)', () => {
    const cols = SCHEMA_BY_COLLECTION.get('task_instances')!.columns.map(c => `task_instances.${c.name}`)
    const have = new Set(cols.filter(c => c !== 'task_instances.callback_pending'))
    expect(buildAddColumnDdl(new Set(['task_instances']), have)).toEqual(['ALTER TABLE task_instances ADD COLUMN callback_pending STRING(2048)'])
    expect(buildAddColumnDdl(new Set(['task_instances']), new Set(cols))).toEqual([])
  })
})

describe('SPANNER_TABLE_PREFIX — tables in a database shared with another application', () => {
  const prefixed = buildDdl(prefixedSchemas('airflow_'))

  it('prefixes every table and index, and indexes point at the prefixed tables', () => {
    expect(prefixed).toContain('CREATE UNIQUE NULL_FILTERED INDEX airflow_dag_runs_dag_id_logical_date_uq ON airflow_dag_runs(ns, dag_id, logical_date)')
    const tables = prefixed.map(s => /^CREATE TABLE (\w+)/.exec(s)?.[1]).filter(Boolean) as string[]
    const indexes = prefixed.map(s => /INDEX (\w+) ON (\w+)\(/.exec(s)).filter(Boolean) as RegExpExecArray[]
    expect(tables.length).toBe(ddl.filter(s => s.startsWith('CREATE TABLE')).length)
    for (const t of tables) expect(t.startsWith('airflow_'), t).toBe(true)
    for (const m of indexes) expect(m[1].startsWith('airflow_') && m[2].startsWith('airflow_'), m[0]).toBe(true)
    expect(new Set(indexes.map(m => m[1])).size).toBe(indexes.length)
  })

  it('keeps the logical collection names, so the application code is unchanged', () => {
    const ti = prefixedSchemas('airflow_').find(s => s.collection === 'task_instances')!
    expect(ti.table).toBe('airflow_task_instances')
    expect(SCHEMA_BY_COLLECTION.get('task_instances')!.table).toBe('task_instances')   // the default layout is untouched
  })

  it('adds missing columns to the prefixed table', () => {
    const schemas = prefixedSchemas('airflow_')
    const cols = schemas.find(s => s.collection === 'task_instances')!.columns.map(c => `airflow_task_instances.${c.name}`)
    const have = new Set(cols.filter(c => c !== 'airflow_task_instances.callback_pending'))
    expect(buildAddColumnDdl(new Set(['airflow_task_instances']), have, schemas))
      .toEqual(['ALTER TABLE airflow_task_instances ADD COLUMN callback_pending STRING(2048)'])
    // An unprefixed table of the same name (another application's) is not ours to alter
    expect(buildAddColumnDdl(new Set(['task_instances']), new Set(), schemas)).toEqual([])
  })

  it('accepts only identifier-safe prefixes', () => {
    expect(readTablePrefix({})).toBe('')
    expect(readTablePrefix({ SPANNER_TABLE_PREFIX: ' airflow_ ' })).toBe('airflow_')
    for (const bad of ['1x_', 'air-flow_', 'a;DROP TABLE x', '_x']) {
      expect(() => readTablePrefix({ SPANNER_TABLE_PREFIX: bad }), bad).toThrow(/SPANNER_TABLE_PREFIX/)
    }
  })
})

describe('SPANNER_API_ENDPOINT', () => {
  const base = { SPANNER_PROJECT_ID: 'p', SPANNER_INSTANCE_ID: 'i', SPANNER_DATABASE_ID: 'd' }

  it('is unset by default, and a host or URL gives the host', () => {
    expect(readSpannerConfig(base).apiEndpoint).toBeNull()
    expect(readSpannerConfig({ ...base, SPANNER_API_ENDPOINT: 'spanner-nonprod.p.googleapis.com' }).apiEndpoint).toBe('spanner-nonprod.p.googleapis.com')
    expect(readSpannerConfig({ ...base, SPANNER_API_ENDPOINT: 'https://spanner-nonprod.p.googleapis.com/' }).apiEndpoint).toBe('spanner-nonprod.p.googleapis.com')
  })

  it('rejects anything that is not a host name', () => {
    expect(() => readSpannerConfig({ ...base, SPANNER_API_ENDPOINT: 'host/path?x' })).toThrow(/SPANNER_API_ENDPOINT must be a host name/)
  })
})
