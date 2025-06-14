import type { Pool } from "pg";
import { escapeIdentifier } from "pg";
import type { UmzugStorage } from "umzug";

type StorageOptions = {
  /**
   * The name of the schema to use for the migrations-tracking table.
   * Defaults to "migrations".
   */
  readonly schemaName?: string;

  /**
   * The name of the table to use for tracking migrations.
   * Defaults to "migrations".
   */
  readonly tableName?: string;

  /**
   * The configured instance of pg.Pool.
   */
  readonly pool: Pool;
};

export class PostgresStorage implements UmzugStorage {
  private readonly pool: Pool;
  private readonly schemaIdentifier: string;
  private readonly qualifiedTableIdentifier: string;

  constructor({
    pool,
    schemaName = "migrations",
    tableName = "migrations",
  }: StorageOptions) {
    this.pool = pool;
    this.schemaIdentifier = escapeIdentifier(schemaName);
    this.qualifiedTableIdentifier = `${
      this.schemaIdentifier
    }.${escapeIdentifier(tableName)}`;
  }

  private async executeWithMigrationsTable<T>(
    operation: () => Promise<T>
  ): Promise<T> {
    try {
      return await operation();
    } catch (err) {
      // PostgreSQL error code '42P01' indicates undefined_table
      if (err instanceof Error && "code" in err && err.code === "42P01") {
        await this.pool.query(`
          CREATE SCHEMA IF NOT EXISTS ${this.schemaIdentifier};
          CREATE TABLE IF NOT EXISTS ${this.qualifiedTableIdentifier} (
            "name" varchar PRIMARY KEY,
            "applied_at" timestamptz NOT NULL DEFAULT now()
          );
        `);

        return await operation();
      }
      throw err;
    }
  }

  public async logMigration(opts: { name: string }): Promise<void> {
    await this.executeWithMigrationsTable(() =>
      this.pool.query(
        `INSERT INTO ${this.qualifiedTableIdentifier} ("name") VALUES ($1)`,
        [opts.name]
      )
    );
  }

  public async unlogMigration(opts: { name: string }): Promise<void> {
    await this.executeWithMigrationsTable(() =>
      this.pool.query(
        `DELETE FROM ${this.qualifiedTableIdentifier} WHERE "name" = $1`,
        [opts.name]
      )
    );
  }

  public async executed(): Promise<string[]> {
    const migrations = await this.executeWithMigrationsTable(() =>
      this.pool.query(`
          SELECT "name"
          FROM ${this.qualifiedTableIdentifier}
          ORDER BY "applied_at" ASC
        `)
    );

    return migrations.rows.map((migration) => migration.name);
  }
}
