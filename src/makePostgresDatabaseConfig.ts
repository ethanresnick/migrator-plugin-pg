import {
  isSnapshotScript,
  toFileBaseName,
  type DatabaseConfig,
  type SnapshotResult,
} from "@ethanresnick/migrator";
import { exec, spawn } from "child_process";
import { createReadStream } from "fs";
import { readFile } from "fs/promises";
import { createRequire } from "module";
import { Client, Pool, escapeIdentifier, type ClientConfig } from "pg";
import type { Readable } from "stream";
import { isNonEmptyArray } from "type-party/runtime/nonempty.js";
import { promisify } from "util";
import { PostgresStorage } from "./PostgresStorage.js";

const execAsync = promisify(exec);
const require = createRequire(import.meta.url);

const postgresSupportedScriptFormats = ["sql", "cjs"] as const;
type PostgresSupportedScriptFormats =
  (typeof postgresSupportedScriptFormats)[number];

type PostgresContext = { pool: Pool };

/**
 * Per-run bookkeeping that lets the plugin validate the database's views once,
 * at the end of the run, instead of after every script. Scanning every view is
 * expensive on a production-sized database, so a run that applies no scripts —
 * the common case in local development — must not pay for it at all.
 */
type ViewValidationState = {
  /**
   * True once an `up` or a `down` has started. Only a run that touched the
   * schema can have broken a view.
   */
  migrationAttempted: boolean;

  /**
   * True once a script has thrown. Broken views are an expected consequence of
   * a partly-applied run, so validation must not hide the error that caused it.
   */
  migrationFailed: boolean;
};

/**
 * The context the plugin passes to scripts. It carries the view-validation
 * state so that `resolveScript` can record what the run did and
 * `destroyContext` can decide whether to validate.
 */
type PostgresRunContext = PostgresContext & {
  viewValidation: ViewValidationState;
};

function makeViewValidationState(): ViewValidationState {
  return { migrationAttempted: false, migrationFailed: false };
}

/**
 * Reads a few rows from every view in the database. A view whose underlying
 * table or column a migration renamed or dropped stays in the catalog and only
 * fails when it's selected from, so this is how such breakage is caught.
 */
async function validatePostgresViews(pool: Pool): Promise<void> {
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
        FROM ${escapeIdentifier(it.schemaName)}.${escapeIdentifier(it.viewName)}
        LIMIT 10`);
    }),
  );
}

/**
 * Wraps a script's `up`/`down` so the run records that a migration was
 * attempted, and whether it failed, for the final view validation.
 */
function recordMigrationAttempt(
  state: ViewValidationState,
  runMigration: () => Promise<unknown>,
): () => Promise<void> {
  return async () => {
    state.migrationAttempted = true;
    try {
      await runMigration();
    } catch (error) {
      state.migrationFailed = true;
      throw error;
    }
  };
}

export function makePostgresDatabaseConfig<Environment extends string>(opts: {
  defaultScriptFormat: PostgresSupportedScriptFormats;
  scriptsDirectory: string;
  defaultEnvironment?: Environment | undefined;
  driverOpts: { [K in Environment]: ClientConfig & { database: string } };
  snapshot?: {
    /** Postgres version for Docker container (default: '17') */
    postgresVersion?: string;

    /**
     * Include OWNER TO clauses in the snapshot.
     * If false, all objects will be owned by the user running the restore.
     * Default: true
     */
    includeOwnership?: boolean;

    /**
     * Include GRANT/REVOKE statements in the snapshot.
     * If false, default privileges will apply after restore.
     * Default: true
     */
    includePrivileges?: boolean;

    /**
     * Include CREATE ROLE statements in the schema snapshot. Roles are
     * cluster-level objects and are dumped using pg_dumpall --roles-only.
     * Passwords are not included by default. Individual roles can be excluded
     * if they're created outside of the migrations.
     */
    includeRoles?: false | {
      includePasswords?: boolean;
      toSkip?: string[];
    };

    /**
     * Path to an init script that will be mounted into the Docker container
     * at /docker-entrypoint-initdb.d/init.sh and run before migrations are applied.
     * Useful for creating roles/users that are referenced by the migrations.
     */
    initScriptPath?: string;

    /**
     * If the migrations are themselves tracked in the same database, then the
     * storage system may create a schema to track them before the snapshot can
     * be applied, such that the snapshod also creating that schema will result
     * in a "schema already exists" error. To avoid that, set this to the name
     * of the schema holding the migrations, and that schema will not appear in
     * the snapshot.
     */
    migrationsSchemaName?: string;

    /**
     * If some roles are created outside of the 
     */
    rolesToSkip?: string[];

    /**
     * Additional environment variables to pass to the Docker container.
     * Useful for configuring init scripts or Postgres settings.
     * Example: { MY_VAR: "value", POSTGRES_INITDB_ARGS: "--data-checksums" }
     */
    dockerEnv?: Record<string, string>;

    /**
     * Role to use to take the snapshot.
     * This role must have the necessary permissions to take the snapshot.
     * Default: "postgres"
     */
    snapshotUser?: {
      name: string;
      password: string;
    },

    /**
     * Code to run after the snapshot has been applied to the database.
     * Useful for things like setting role passwords.
     */
    postSnapshotHook?: (context: PostgresContext) => Promise<void>;
  };
}): DatabaseConfig<
  Environment,
  PostgresSupportedScriptFormats,
  PostgresRunContext
> {
  const {
    driverOpts,
    scriptsDirectory,
    defaultScriptFormat,
    defaultEnvironment,
  } = opts;
  const supportedEnvironments = Object.keys(driverOpts) as Environment[];

  if (
    defaultEnvironment !== undefined &&
    !supportedEnvironments.includes(defaultEnvironment)
  ) {
    throw new Error(
      `Default environment, if given, must be a key of driverOpts. ` +
        `Got ${defaultEnvironment} but supported environments are ${supportedEnvironments.join(
          ", ",
        )}.`,
    );
  }

  if (!isNonEmptyArray(supportedEnvironments)) {
    throw new Error(
      `Driver configuration for at least one environment must be provided.`,
    );
  }

  // maxUses 1 makes sure that per-session state doesn't accidentally persist
  // across migrations. See github.com/brianc/node-postgres/issues/391
  const poolsByEnvironment = Object.fromEntries(
    supportedEnvironments.map((env) => [
      env,
      new Pool({ ...driverOpts[env], maxUses: 1 }),
    ]),
  ) satisfies Record<string, Pool> as Record<Environment, Pool>;

  return {
    supportedEnvironments,
    defaultEnvironment,
    supportedScriptFormats: postgresSupportedScriptFormats,
    defaultScriptFormat,
    scriptsDirectory,

    createStorage(env) {
      return new PostgresStorage({
        pool: poolsByEnvironment[env],
      });
    },

    createContext(env) {
      return {
        pool: poolsByEnvironment[env],
        viewValidation: makeViewValidationState(),
      };
    },

    async destroyContext(context) {
      try {
        const { migrationAttempted, migrationFailed } = context.viewValidation;

        if (migrationAttempted) {
          try {
            await validatePostgresViews(context.pool);
          } catch (error) {
            // The script's error is the one worth reporting, so only surface a
            // validation failure if every script succeeded.
            if (!migrationFailed) {
              throw error;
            }

            console.error(
              "PostgreSQL view validation also failed after a migration error:",
              error,
            );
          }
        }
      } finally {
        await context.pool.end();
      }
    },

    resolveScript(params) {
      const { path: scriptPath, name } = params;
      const { pool } = params.context;

      const baseResult = scriptPath.endsWith(".cjs")
        ? {
            name: params.name,
            async up() {
              const { up } = require(scriptPath);
              await up(params.context);
            },
            async down() {
              const { down } = require(scriptPath);
              if (!down) {
                throw new Error(`No down function found in ${scriptPath}`);
              }

              await down(params.context);
            },
          }
        : isSnapshotScript(toFileBaseName(name))
          ? {
              // Snapshot SQL files use COPY statements which require psql
              name: params.name,
              async up() {
                const stream = createReadStream(scriptPath, "utf8");
                await executeSqlViaPsql(pool, stream, {
                  onErrorStop: true,
                });
                if (opts.snapshot?.postSnapshotHook) {
                  await opts.snapshot.postSnapshotHook(params.context);
                }
              },
            }
          : {
              name: params.name,
              async up() {
                const sql = await readFile(scriptPath, "utf8");
                const client = await pool.connect();
                try {
                  await client.query(sql);
                } finally {
                  await client.release();
                }
              },
            };

      // Views are validated once for the whole run, in destroyContext, rather
      // than after each script here; these wrappers only record what the run
      // did so that destroyContext knows whether to validate and what to do
      // with a validation error.
      const { viewValidation } = params.context;
      const baseDown = baseResult.down;

      return {
        ...baseResult,
        up: recordMigrationAttempt(viewValidation, () => baseResult.up()),
        ...(baseDown
          ? { down: recordMigrationAttempt(viewValidation, () => baseDown()) }
          : {}),
      };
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
        it.trim() === "" ? it : `      await client.query("${it}");`,
      )
      .join("\n")}
    } finally {
      await client.release();
    }
  }
}`
        : defaultSqlStatements.join("\n") + "\n";
    },

    async dropDbAndDisconnect(env) {
      // Verify that the user provided valid credentials for the db we're
      // trying to drop, and that it exists, by trying to connect to it;
      // throw if we can't.
      const client = await poolsByEnvironment[env].connect();
      await client.release();

      // Now, connect to the default `postgres` db, rather than the db that we
      // want to drop, because, in postgres, the database currently connected
      // to cannot be dropped.
      const databaseName = driverOpts[env].database;

      const client2 = new Client({ ...driverOpts[env], database: "postgres" });
      await client2.connect();
      try {
        await client2.query(
          `DROP DATABASE ${escapeIdentifier(databaseName)} WITH (FORCE);`,
        );
      } finally {
        await client2.end();
      }
    },

    async prepareDbAndDisconnect(env) {
      const client = await new Client({
        ...driverOpts[env],
        database: "postgres",
      });
      await client.connect();
      try {
        await client.query(
          `CREATE DATABASE ${escapeIdentifier(driverOpts[env].database)};`,
        );
      } finally {
        await client.end();
      }
    },

    async generateSnapshot(
      scripts: Array<{ path: string; name: string }>,
      env?: Environment,
    ): Promise<SnapshotResult> {
      const effectiveEnv =
        env ?? opts.defaultEnvironment ?? supportedEnvironments[0]!;
      const headerComment = buildSqlSnapshotHeaderComment(scripts);
      const containerName = `migrator-snapshot-${Date.now()}`;
      const pgVersion = opts.snapshot?.postgresVersion ?? "17";
      const containerPort = 5432;
      const initScriptPath = opts.snapshot?.initScriptPath;
      const dockerEnv = opts.snapshot?.dockerEnv ?? {};
      const databaseName = driverOpts[effectiveEnv].database;

      try {
        // 1. Start Postgres container with a published port
        console.log(`Starting Postgres ${pgVersion} container...`);
        const initVolumeMount = initScriptPath
          ? `-v "${initScriptPath}:/docker-entrypoint-initdb.d/init.sh" `
          : "";
        const customEnvFlags = Object.entries(dockerEnv)
          // Escape any single quotes in the value
          .map(([key, value]) => `-e '${key}=${value.replace(/'/g, "'\\''")}'`)
          .join(" ");

        const dockerCmd =
          `docker run -d --name ${containerName} ` +
          `-p ${containerPort} ` +
          initVolumeMount +
          `-e POSTGRES_PASSWORD=postgres ` +
          `-e POSTGRES_HOST_AUTH_METHOD=trust ` +
          `-e POSTGRES_DB=${databaseName} ` +
          (customEnvFlags ? `${customEnvFlags} ` : "") +
          `postgres:${pgVersion}`;

        try {
          const { stderr } = await execAsync(dockerCmd);
          if (stderr) {
            console.warn(`Docker warning: ${stderr}`);
          }
        } catch (e) {
          const error = e as Error & { stderr?: string };
          throw new Error(
            `Failed to start Docker container: ${error.message}\n${error.stderr || ""}`,
          );
        }

        // 2. Wait for container to be in running state
        console.log("Waiting for Postgres to be ready...");
        await waitForContainerRunning(containerName);
        await waitForPostgresReady(containerName);

        // 4. Get the mapped port
        const hostPort = await getContainerPort(containerName, containerPort);

        // 5. Create a pool connected to the container
        const snapshotPool = new Pool({
          host: "localhost",
          port: hostPort,
          user: opts.snapshot?.snapshotUser?.name ?? "postgres",
          ...(opts.snapshot?.snapshotUser?.password ? { password: opts.snapshot.snapshotUser.password } : {}),
          database: databaseName,
          max: 1,
        });

        const snapshotContext: PostgresRunContext = {
          pool: snapshotPool,
          viewValidation: makeViewValidationState(),
        };

        try {
          // Apply all scripts using resolveScript
          console.log(
            `Applying ${scripts.length} scripts to ephemeral database...`,
          );
          for (const script of scripts) {
            console.log(`  Applying: ${script.name}`);
            const runnable = this.resolveScript({
              name: script.name,
              path: script.path,
              context: snapshotContext,
            });
            await runnable.up({
              name: script.name,
              path: script.path,
              context: snapshotContext,
            });
          }

          // This path never calls destroyContext, so it validates the views
          // itself; a snapshot must not capture a schema with a broken view.
          if (snapshotContext.viewValidation.migrationAttempted) {
            console.log("Validating views...");
            await validatePostgresViews(snapshotPool);
          }
        } finally {
          // Otherwise an open pool's idle clients can keep the process alive
          // after a failure here.
          await snapshotPool.end();
        }

        // Build pg_dump flags based on options
        const includeOwnership = opts.snapshot?.includeOwnership ?? true;
        const includePrivileges = opts.snapshot?.includePrivileges ?? true;

        // Dumping roles will put (hashed) passwords in the snapshot, which is
        // not desirable usually.
        const includeRoles = opts.snapshot?.includeRoles ?? {
          includePasswords: false,
          toSkip: [],
        };

        const ownerFlag = includeOwnership ? "" : "--no-owner ";
        const privilegesFlag = includePrivileges ? "" : "--no-privileges ";
        const migrationsSchemaFlag = opts.snapshot?.migrationsSchemaName
          ? `--exclude-schema=${opts.snapshot.migrationsSchemaName} `
          : "";

        // Dump roles if requested (roles are cluster-level, need pg_dumpall)
        let rolesDump = "";
        if (includeRoles) {
          console.log("Dumping roles...");
          const { stdout: rawRolesDump } = await execAsync(
            `docker exec ${containerName} pg_dumpall -U postgres --roles-only${includeRoles.includePasswords ? "" : " --no-role-passwords"}`,
          );
          // Filter out the default postgres superuser role since it always exists
          rolesDump = rawRolesDump
            .split("\n")
            .filter((line) => {
              const rolesToSkip = ["postgres", ...(includeRoles.toSkip ?? [])];
              // Skip CREATE ROLE postgres and ALTER ROLE postgres lines, plus
              // other roles in the toSkip list
              const trimmed = line.trim();
              return !rolesToSkip.some(r => (
                trimmed.startsWith(`CREATE ROLE ${r}`) ||
                trimmed.startsWith(`ALTER ROLE ${r}`)
              ));
            })
            .join("\n")
            .trim();
          if (rolesDump) {
            rolesDump = "-- Roles\n" + rolesDump + "\n\n";
          }
        }

        // Dump schema only. Doing two dumps is slower, but makes the snapshot
        // easier to read.
        console.log("Dumping schema...");
        const { stdout: schemaDump } = await execAsync(
          `docker exec ${containerName} pg_dump -U postgres -d ${databaseName} ` +
            `--schema-only ${ownerFlag}${privilegesFlag}${migrationsSchemaFlag}`,
        );

        // Dump data only using COPY format (fast loading)
        console.log("Dumping data...");
        const { stdout: dataDump } = await execAsync(
          `docker exec ${containerName} pg_dump -U postgres -d ${databaseName} ` +
            `--data-only ${ownerFlag}${privilegesFlag}${migrationsSchemaFlag}`,
        );

        const schemaContent =
          headerComment +
          rolesDump +
          wrapInTransaction(schemaDump + "\n\n" + dataDump);

        return {
          migrationScriptContent: schemaContent,
          format: "sql",
        };
      } finally {
        // Cleanup container
        console.log("Cleaning up container...");
        await execAsync(`docker rm -f ${containerName}`).catch(() => {});
      }
    },
  };
}

function wrapInTransaction(sql: string): string {
  return `BEGIN;\n\n${sql}\nCOMMIT;\n`;
}

/**
 * Executes SQL via psql, which properly handles COPY FROM stdin statements.
 * Regular client.query() cannot handle the COPY protocol.
 * Accepts either a string or a readable stream for streaming large files.
 *
 * @param options.onErrorStop - When true (default), psql exits on first error. When false,
 *   psql continues on errors—useful for pg_dumpall output where "role already exists" and
 *   similar errors are expected and harmless per PostgreSQL docs.
 */
async function executeSqlViaPsql(
  pool: Pool,
  sqlOrStream: string | Readable,
  options?: { onErrorStop?: boolean },
): Promise<void> {
  // Extract connection info from pool.options (exists at runtime but not in TS types)
  const opts = (pool as unknown as { options: Record<string, unknown> })
    .options;
  const host = (opts["host"] as string) || "localhost";
  const port = (opts["port"] as number) || 5432;
  const user = (opts["user"] as string) || "postgres";
  const database = (opts["database"] as string) || "postgres";
  const password = (opts["password"] as string) || "";

  const env: Record<string, string> = { ...process.env } as Record<
    string,
    string
  >;
  if (password) {
    env["PGPASSWORD"] = password;
  }

  const psqlArgs = [
    "-h",
    host,
    "-p",
    String(port),
    "-U",
    user,
    "-d",
    database,
    ...(options?.onErrorStop !== false ? ["-v", "ON_ERROR_STOP=1"] : []),
  ];

  return new Promise((resolve, reject) => {
    const psql = spawn("psql", psqlArgs, {
      env,
      stdio: ["pipe", "pipe", "pipe"],
    });

    let stderr = "";
    let stdout = "";

    psql.stdout.on("data", (data: Buffer) => {
      stdout += data.toString();
    });

    psql.stderr.on("data", (data: Buffer) => {
      stderr += data.toString();
    });

    // EPIPE occurs when psql exits before consuming all input (e.g., on SQL error
    // with ON_ERROR_STOP=1). Don't propagate - the 'close' handler will report the exit code.
    psql.stdin.on("error", (err: NodeJS.ErrnoException) => {
      if (err.code !== "EPIPE") {
        reject(err);
      }
    });

    psql.on("error", (error) => {
      reject(new Error(`Failed to spawn psql: ${error.message}`));
    });

    psql.on("close", (code) => {
      if (code === 0) {
        resolve();
      } else {
        reject(
          new Error(
            `Failed to execute SQL via psql (exit code ${code}):\n${stderr || stdout}`,
          ),
        );
      }
    });

    if (typeof sqlOrStream === "string") {
      psql.stdin.write(sqlOrStream);
      psql.stdin.end();
    } else {
      sqlOrStream.on("error", (err) => reject(err));
      sqlOrStream.pipe(psql.stdin);
    }
  });
}

function buildSqlSnapshotHeaderComment(
  scripts: Array<{ name: string }>,
): string {
  return `-- SNAPSHOT MIGRATION
-- Generated: ${new Date().toISOString()}
--
-- This snapshot replaces the following ${scripts.length} scripts:
${scripts.map((s) => `--   ${s.name}`).join("\n")}
--
-- DO NOT EDIT MANUALLY

`;
}

async function waitForContainerRunning(
  containerName: string,
  maxAttempts = 30,
): Promise<void> {
  for (let i = 0; i < maxAttempts; i++) {
    try {
      const { stdout } = await execAsync(
        `docker inspect -f '{{.State.Status}}' ${containerName}`,
      );
      const status = stdout.trim();

      if (status === "running") {
        return;
      }

      if (status === "exited" || status === "dead") {
        const { stdout: logs } = await execAsync(
          `docker logs ${containerName} 2>&1`,
        );
        throw new Error(
          `Container exited unexpectedly with status: ${status}\nLogs:\n${logs}`,
        );
      }

      // Status might be "created" or "starting", wait and retry
      await sleep(500);
    } catch (e) {
      if (e instanceof Error && e.message.includes("exited unexpectedly")) {
        throw e;
      }
      // Inspection failed, wait and retry
      await sleep(500);
    }
  }

  throw new Error(
    `Container ${containerName} did not reach running state after ${maxAttempts} attempts`,
  );
}

async function waitForPostgresReady(
  containerName: string,
  maxAttempts = 30,
): Promise<void> {
  for (let i = 0; i < maxAttempts; i++) {
    // First check if container is still running
    try {
      const { stdout: status } = await execAsync(
        `docker inspect -f '{{.State.Status}}' ${containerName}`,
      );
      const containerStatus = status.trim();
      if (containerStatus === "exited" || containerStatus === "dead") {
        // Container died, get logs for debugging
        const { stdout: logs } = await execAsync(
          `docker logs ${containerName} 2>&1`,
        );
        throw new Error(
          `Postgres container exited unexpectedly. Status: ${containerStatus}\nLogs:\n${logs}`,
        );
      }
    } catch (e) {
      if (e instanceof Error && e.message.includes("exited unexpectedly")) {
        throw e;
      }
      // Container might not exist yet, continue waiting
    }

    // Check if postgres is ready
    try {
      await execAsync(`docker exec ${containerName} pg_isready -U postgres`);
      return;
    } catch {
      if (i < maxAttempts - 1) {
        await sleep(1000);
      }
    }
  }

  // Final attempt failed, get logs for debugging
  try {
    const { stdout: logs } = await execAsync(
      `docker logs ${containerName} 2>&1`,
    );
    throw new Error(
      `Postgres container ${containerName} failed to become ready after ${maxAttempts} attempts.\nLogs:\n${logs}`,
    );
  } catch (e) {
    if (e instanceof Error && e.message.includes("failed to become ready")) {
      throw e;
    }
    throw new Error(
      `Postgres container ${containerName} failed to become ready after ${maxAttempts} attempts.`,
    );
  }
}

async function getContainerPort(
  containerName: string,
  containerPort: number,
): Promise<number> {
  const { stdout } = await execAsync(
    `docker port ${containerName} ${containerPort}`,
  );
  // Output like "0.0.0.0:55432" or ":::55432"
  const match = stdout.match(/:(\d+)/);
  if (!match) {
    throw new Error(`Could not determine mapped port for ${containerName}`);
  }
  return parseInt(match[1]!, 10);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
