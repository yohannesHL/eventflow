import pg from 'pg'

export const WORKFLOW_READY_CHANNEL = 'eventflow_workflow_ready'

export interface NotifyListener {
  start(): Promise<void>
  stop(): Promise<void>
  onNotification(handler: (workflowId: string) => void): void
}

export function createNotifyListener(connectionString: string): NotifyListener {
  let client: pg.Client | null = null
  let handler: ((workflowId: string) => void) | null = null

  return {
    async start() {
      client = new pg.Client({ connectionString })
      await client.connect()
      await client.query(`LISTEN ${WORKFLOW_READY_CHANNEL}`)
      client.on('notification', (msg) => {
        if (msg.channel === WORKFLOW_READY_CHANNEL && msg.payload && handler) {
          handler(msg.payload)
        }
      })
    },

    async stop() {
      if (client) {
        await client.query(`UNLISTEN ${WORKFLOW_READY_CHANNEL}`)
        await client.end()
        client = null
      }
    },

    onNotification(h) {
      handler = h
    },
  }
}

export async function notifyWorkflowReady(
  db: pg.Pool | pg.Client,
  workflowId: string,
): Promise<void> {
  await db.query(`SELECT pg_notify($1, $2)`, [WORKFLOW_READY_CHANNEL, workflowId])
}
