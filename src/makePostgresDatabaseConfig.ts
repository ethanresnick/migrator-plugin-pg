import { wrapMigration, type DatabaseConfig } from "@ethanresnick/migrator";
import { readFileSync } from "fs";
import { createRequire } from "module";
import { Client, Pool, escapeIdentifier, type ClientConfig } from "pg";
import { PostgresStorage } from "./PostgresStorage.js";

const require = createRequire(import.meta.url);

const postgresSupportedScriptFormats = ["sql", "cjs"] as const;
type PostgresSupportedScriptFormats =
  (typeof postgresSupportedScriptFormats)[number];

type PostgresContext = { pool: Pool };

export function makePostgresDatabaseConfig(opts: {
  defaultScriptFormat: PostgresSupportedScriptFormats;
  scriptsDirectory: string;
  driverOpts: ClientConfig & { database: string };
}): DatabaseConfig<PostgresSupportedScriptFormats, PostgresContext> {
  const { driverOpts, scriptsDirectory, defaultScriptFormat } = opts;

  // maxUses 1 makes sure that per-session state doesn't accidentally persist
  // across migrations. See github.com/brianc/node-postgres/issues/391
  const pool = new Pool({ ...driverOpts, maxUses: 1 });

  return {
    supportedScriptFormats: postgresSupportedScriptFormats,
    defaultScriptFormat,
    scriptsDirectory,

    createStorage() {
      return new PostgresStorage({ pool });
    },

    createContext() {
      return { pool };
    },

    destroyContext(context) {
      return context.pool.end();
    },

    resolveScript(params) {
      const { path } = params;
      const { pool: pool } = params.context;

      const baseResult = path.endsWith(".cjs")
        ? {
            name: params.name,
            async up() {
              const { up } = require(path);
              await up(params.context);
            },
            async down() {
              const { down } = require(path);
              if (!down) {
                throw new Error(`No down function found in ${path}`);
              }

              await down(params.context);
            },
          }
        : {
            name: params.name,
            async up() {
              const sql = readFileSync(path, "utf8");
              const client = await pool.connect();
              try {
                await client.query(sql);
              } finally {
                await client.release();
              }
            },
          };

      async function validatePostgresViews() {
        const views = await pool.query(`
            SELECT 
              table_schema as "schemaName",
              table_name as "viewName"
            FROM information_schema.views 
            WHERE LOWER(table_schema) NOT IN ('information_schema', 'pg_catalog')
            AND table_name NOT LIKE 'pg_stat_statements%'
          `);

        await Promise.all(
          views.rows.map(async (it) => {
            await pool.query(`
              SELECT * 
              FROM ${escapeIdentifier(it.schemaName)}.${escapeIdentifier(
              it.viewName
            )}
              LIMIT 10`);
          })
        );
      }

      return wrapMigration({ runAfter: validatePostgresViews }, baseResult);
    },

    getTemplate(filePath: string) {
      const defaultSqlStatements = [
        "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE;",
        "SET LOCAL lock_timeout = '15s';",
        "SET LOCAL transaction_timeout = '1h';",
        "SET LOCAL statement_timeout = '120s';",
        "\n\n",
        "COMMIT",
      ];

      return filePath.endsWith(".cjs")
        ? `module.exports = {
  /** @type {import("umzug").MigrationFn<{pool: import("pg").Pool}>} */
  async up ({ pool }) {
    const client = await pool.connect();
    try {
    ${defaultSqlStatements
      .map((it) =>
        it.trim() === "" ? it : `      await client.query("${it}");`
      )
      .join("\n")}
    } finally {
      await client.release();
    }
  }
}`
        : defaultSqlStatements.join("\n") + "\n";
    },

    async dropDbAndDisconnect() {
      // Verify that the user provided valid credentials for the db we're
      // trying to drop, and that it exists, by trying to connect to it;
      // throw if we can't.
      const client = await pool.connect();
      await client.release();

      // Now, connect to the default `postgres` db, rather than the db that we
      // want to drop, because, in postgres, the database currently connected
      // to cannot be dropped.
      const client2 = new Client({ ...driverOpts, database: "postgres" });
      await client2.connect();
      try {
        await client2.query(
          `DROP DATABASE ${escapeIdentifier(driverOpts.database)} WITH (FORCE);`
        );
      } finally {
        await client2.end();
      }
    },

    async prepareDbAndDisconnect() {
      const client = await new Client({ ...driverOpts, database: "postgres" });
      await client.connect();
      try {
        await client.query(
          `CREATE DATABASE ${escapeIdentifier(driverOpts.database)};`
        );
      } finally {
        await client.end();
      }
    },
  };
}
