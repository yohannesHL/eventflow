import { Migrator, type Kysely, type Migration, type MigrationProvider } from 'kysely'
import * as migration001 from './001-initial.js'

const migrations: Record<string, Migration> = {
  '001-initial': migration001,
}

class EventFlowMigrationProvider implements MigrationProvider {
  async getMigrations(): Promise<Record<string, Migration>> {
    return migrations
  }
}

export async function runMigrations(db: Kysely<unknown>): Promise<void> {
  const migrator = new Migrator({
    db,
    provider: new EventFlowMigrationProvider(),
  })

  const { error, results } = await migrator.migrateToLatest()

  if (results) {
    for (const result of results) {
      if (result.status === 'Success') {
        console.log(`Migration "${result.migrationName}" applied successfully`)
      } else if (result.status === 'Error') {
        console.error(`Migration "${result.migrationName}" failed`)
      }
    }
  }

  if (error) {
    console.error('Migration failed:', error)
    throw error
  }
}

export async function rollbackMigrations(db: Kysely<unknown>): Promise<void> {
  const migrator = new Migrator({
    db,
    provider: new EventFlowMigrationProvider(),
  })

  const { error } = await migrator.migrateDown()
  if (error) {
    console.error('Rollback failed:', error)
    throw error
  }
}
