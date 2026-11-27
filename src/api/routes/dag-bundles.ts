import type { FastifyInstance } from 'fastify'
import { PROCESSOR_STATE, type ProcessorStateDoc } from '../../dag/processor.js'
import { bundleFromEnv, type BundleStatus } from '../../dag/bundles/index.js'

export async function dagBundlesRoutes(app: FastifyInstance): Promise<void> {
  // GET /dag-bundles — where Dags are read from and the version in use, as last reported by the Dag
  // processor (which may run in another process); before its first run, the configured bundle
  app.get('/dag-bundles', async (_req, reply) => {
    const state = await app.mongo.collection<ProcessorStateDoc>(PROCESSOR_STATE).findOne({ _id: 'state' }, { projection: { bundle: 1, parsed_at: 1 } })
    if (state?.bundle) return reply.send({ items: [{ ...state.bundle, parsed_at: state.parsed_at ?? null }] })
    let configured: BundleStatus
    try {
      const s = bundleFromEnv()
      configured = { name: s.name, kind: s.kind, location: s.location, tracking: s.tracking, pinned_version: s.pinnedVersion, version: null, refreshed_at: null, error: null }
    } catch (err) {
      return reply.status(500).send({ error: `Dag bundle misconfigured: ${(err as Error).message}` })
    }
    return reply.send({ items: [{ ...configured, parsed_at: state?.parsed_at ?? null }] })
  })
}
