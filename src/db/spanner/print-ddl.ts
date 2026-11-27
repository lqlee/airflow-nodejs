// Prints the GoogleSQL DDL for the Spanner backend (for a DBA / Terraform / gcloud):
//   npm run spanner:ddl > schema.sql      (SPANNER_TABLE_PREFIX=airflow_ npm run spanner:ddl for prefixed names)
import { buildDdl, prefixedSchemas, readTablePrefix } from './schema.js'

console.log(buildDdl(prefixedSchemas(readTablePrefix())).map(s => `${s};`).join('\n\n'))
