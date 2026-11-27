/**
 * Spanner table layout for the Mongo-style collections.
 *
 * Every collection is one table:  (ns, id) PRIMARY KEY, doc = full document as tagged JSON text,
 * plus a few typed "promoted" columns derived from the doc. The doc is the source of truth;
 * promoted columns only exist so hot queries/sorts/unique constraints run in SQL.
 *   ns  — logical database name (DB_NAME), so many "databases" (tests!) share one Spanner database
 *   id  — _id with a type tag: 'o:<hex>' for ObjectId, 's:<text>' for strings
 *
 * SPANNER_TABLE_PREFIX puts every table and index under a prefix (airflow_dag_runs, …), so the tables
 * can live in a Spanner database shared with another application.
 *
 * A promoted column added later is created by ensureSchema (ALTER TABLE … ADD COLUMN) but NOT
 * backfilled: existing rows read NULL there. Only add one whose value is null/absent on every existing
 * document (a new field), or backfill it yourself. Keep this list to fields that are filtered, sorted
 * or uniquely constrained on a hot path.
 */
export type ColType = 'string' | 'float64' | 'bool' | 'timestamp'

export interface TableSchema {
  /** Logical (Mongo) collection name — what the application asks for. */
  collection: string
  /** Physical Spanner table: the collection name, with SPANNER_TABLE_PREFIX in front. */
  table: string
  columns: Array<{ name: string; type: ColType }>
  /** nullFiltered: rows with a NULL in any indexed column are left out (GoogleSQL NULL_FILTERED) —
   *  needed for "unique when set" constraints, since Spanner unique indexes treat NULLs as equal. */
  indexes: Array<{ name: string; columns: string[]; unique?: boolean; nullFiltered?: boolean }>
}

const S = (name: string) => ({ name, type: 'string' as const })
const N = (name: string) => ({ name, type: 'float64' as const })
const B = (name: string) => ({ name, type: 'bool' as const })
const T = (name: string) => ({ name, type: 'timestamp' as const })
const idx = (collection: string, columns: string[], unique = false, nullFiltered = false) =>
  ({ name: `${collection}_${columns.join('_')}${unique ? '_uq' : ''}`.slice(0, 120), columns, unique, nullFiltered })

const BASE: Array<Omit<TableSchema, 'table'>> = [
  {
    collection: 'dag_runs',
    columns: [S('dag_id'), S('state'), T('created_at'), T('ordering_date'), T('logical_date'), T('run_after'), S('backfill_id'), S('trigger_type')],
    indexes: [idx('dag_runs', ['dag_id', 'state']), idx('dag_runs', ['state']), idx('dag_runs', ['dag_id', 'ordering_date']), idx('dag_runs', ['dag_id', 'logical_date']), idx('dag_runs', ['dag_id', 'logical_date'], true, true), idx('dag_runs', ['dag_id', 'created_at']), idx('dag_runs', ['backfill_id']), idx('dag_runs', ['run_after'])],
  },
  {
    collection: 'task_instances',
    columns: [S('dag_run_id'), S('dag_id'), S('task_id'), N('map_index'), S('state'), T('next_poke_at'), B('is_dynamic_placeholder'), B('is_branch'), B('is_short_circuit'), B('is_hitl'), S('hitl_state'), T('created_at'), S('callback_pending')],
    indexes: [idx('task_instances', ['dag_run_id', 'task_id', 'map_index'], true), idx('task_instances', ['state', 'dag_run_id']), idx('task_instances', ['dag_id', 'state']), idx('task_instances', ['dag_id', 'task_id', 'state']), idx('task_instances', ['callback_pending', 'dag_run_id'], false, true)],
  },
  { collection: 'xcoms', columns: [S('dag_run_id'), S('task_id'), N('map_index'), S('key'), T('pushed_at')], indexes: [idx('xcoms', ['dag_run_id', 'task_id', 'map_index', 'key'], true)] },
  { collection: 'task_instance_tries', columns: [S('dag_run_id'), S('task_id'), N('map_index'), N('try_number')], indexes: [idx('task_instance_tries', ['dag_run_id', 'task_id', 'map_index', 'try_number'])] },
  { collection: 'task_logs', columns: [S('dag_run_id'), S('task_id'), T('ts')], indexes: [idx('task_logs', ['dag_run_id', 'task_id', 'ts'])] },
  { collection: 'dag_paused', columns: [S('dag_id')], indexes: [idx('dag_paused', ['dag_id'], true)] },
  { collection: 'sla_alerts', columns: [S('dag_run_id'), B('acked'), T('fired_at')], indexes: [idx('sla_alerts', ['dag_run_id'], true), idx('sla_alerts', ['acked', 'fired_at'])] },
  { collection: 'deadlines', columns: [S('dag_id'), S('dag_run_id'), B('missed'), T('deadline_time')], indexes: [idx('deadlines', ['missed', 'deadline_time']), idx('deadlines', ['dag_run_id', 'missed']), idx('deadlines', ['dag_id', 'deadline_time'])] },
  { collection: 'api_keys', columns: [B('revoked'), T('created_at'), S('name')], indexes: [idx('api_keys', ['revoked', 'created_at']), idx('api_keys', ['name'])] },
  { collection: 'dataset_events', columns: [S('uri'), T('emitted_at')], indexes: [idx('dataset_events', ['uri', 'emitted_at'])] },
  { collection: 'dataset_watermarks', columns: [S('consumer_dag_id'), S('dataset_uri')], indexes: [idx('dataset_watermarks', ['consumer_dag_id', 'dataset_uri'], true)] },
  { collection: 'dataset_alias_links', columns: [S('alias'), S('uri')], indexes: [idx('dataset_alias_links', ['alias', 'uri'], true)] },
  { collection: 'connections', columns: [S('conn_id'), S('conn_type')], indexes: [idx('connections', ['conn_id'], true), idx('connections', ['conn_type'])] },
  { collection: 'variables', columns: [S('key')], indexes: [idx('variables', ['key'], true)] },
  { collection: 'dag_versions', columns: [S('dag_id'), S('version'), T('first_seen')], indexes: [idx('dag_versions', ['dag_id', 'version'], true), idx('dag_versions', ['dag_id', 'first_seen'])] },
  { collection: 'serialized_dags', columns: [S('dag_id')], indexes: [idx('serialized_dags', ['dag_id'], true)] },
  { collection: 'dag_processor', columns: [], indexes: [] },
  { collection: 'pools', columns: [S('name')], indexes: [idx('pools', ['name'], true)] },
  { collection: 'backfills', columns: [S('dag_id'), S('state'), T('created_at')], indexes: [idx('backfills', ['dag_id', 'created_at']), idx('backfills', ['state'])] },
  { collection: 'scheduler_instances', columns: [T('heartbeat_at')], indexes: [idx('scheduler_instances', ['heartbeat_at'])] },
  { collection: 'scheduler_leases', columns: [], indexes: [] },
  { collection: 'claim_locks', columns: [], indexes: [] },
  { collection: 'ui_sessions', columns: [S('key_hash'), T('expires_at')], indexes: [idx('ui_sessions', ['key_hash'], true), idx('ui_sessions', ['expires_at'])] },
  { collection: 'event_logs', columns: [S('dag_id'), S('dag_run_id'), S('event_type'), T('created_at')], indexes: [idx('event_logs', ['dag_id', 'created_at']), idx('event_logs', ['dag_run_id', 'created_at']), idx('event_logs', ['event_type', 'created_at'])] },
]

/** The unprefixed layout. */
export const SCHEMAS: TableSchema[] = BASE.map(s => ({ ...s, table: s.collection }))
export const SCHEMA_BY_COLLECTION = new Map(SCHEMAS.map(s => [s.collection, s]))

const PREFIX = /^[A-Za-z][A-Za-z0-9_]{0,63}$/
const MAX_NAME = 128   // Spanner identifier limit

/** SPANNER_TABLE_PREFIX ('' when unset). Throws on a value that is not a valid identifier start. */
export function readTablePrefix(env: NodeJS.ProcessEnv = process.env): string {
  const prefix = env.SPANNER_TABLE_PREFIX?.trim() ?? ''
  if (prefix && !PREFIX.test(prefix)) {
    throw new Error(`SPANNER_TABLE_PREFIX must start with a letter and hold only letters, digits and _ (max 64), got '${prefix}'`)
  }
  return prefix
}

/** The layout with every table and index name prefixed. */
export function prefixedSchemas(prefix: string): TableSchema[] {
  if (!prefix) return SCHEMAS
  return SCHEMAS.map(s => ({
    ...s,
    table: `${prefix}${s.table}`,
    indexes: s.indexes.map(i => ({ ...i, name: `${prefix}${i.name}`.slice(0, MAX_NAME) })),
  }))
}

const SQL_TYPE: Record<ColType, string> = { string: 'STRING(2048)', float64: 'FLOAT64', bool: 'BOOL', timestamp: 'TIMESTAMP' }

/** ALTER TABLE statements for promoted columns missing from tables that already exist ("table.column" keys). */
export function buildAddColumnDdl(haveTables: Set<string>, haveColumns: Set<string>, schemas: TableSchema[] = SCHEMAS): string[] {
  return schemas.filter(s => haveTables.has(s.table)).flatMap(s => s.columns
    .filter(c => !haveColumns.has(`${s.table}.${c.name}`))
    .map(c => `ALTER TABLE ${s.table} ADD COLUMN ${c.name} ${SQL_TYPE[c.type]}`))
}

/** GoogleSQL DDL for every table and index (ns is always the leading index column). */
export function buildDdl(schemas: TableSchema[] = SCHEMAS): string[] {
  const out: string[] = []
  for (const s of schemas) {
    const cols = ['  ns STRING(128) NOT NULL', '  id STRING(64) NOT NULL', '  doc STRING(MAX) NOT NULL', ...s.columns.map(c => `  ${c.name} ${SQL_TYPE[c.type]}`)]
    out.push(`CREATE TABLE ${s.table} (\n${cols.join(',\n')}\n) PRIMARY KEY (ns, id)`)
    for (const i of s.indexes) {
      out.push(`CREATE ${i.unique ? 'UNIQUE ' : ''}${i.nullFiltered ? 'NULL_FILTERED ' : ''}INDEX ${i.name} ON ${s.table}(ns, ${i.columns.join(', ')})`)
    }
  }
  return out
}
