import { exec } from "child_process";
import { mkdirSync, rmSync, writeFileSync } from "fs";
import assert from "node:assert/strict";
import { afterEach, before, beforeEach, describe, it } from "node:test";
import { tmpdir } from "os";
import path from "path";
import { Client, Pool } from "pg";
import { promisify } from "util";

import { makePostgresDatabaseConfig } from "../makePostgresDatabaseConfig.js";

const execAsync = promisify(exec);

// =============================================================================
// Test Configuration
// =============================================================================

const TEST_DB_PREFIX = "migrator_snapshot_test";
const PG_VERSION = "17";

// Connection config for test database management
const POSTGRES_CONFIG = {
  host: "localhost",
  port: 5432,
  user: "postgres",
  password: "postgres",
};

// =============================================================================
// Test Utilities
// =============================================================================

/**
 * Creates a unique test database name
 */
function uniqueDbName(): string {
  return `${TEST_DB_PREFIX}_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
}

/**
 * Creates a test database
 */
async function createTestDb(dbName: string): Promise<void> {
  const client = new Client({ ...POSTGRES_CONFIG, database: "postgres" });
  await client.connect();
  try {
    await client.query(`CREATE DATABASE "${dbName}"`);
  } finally {
    await client.end();
  }
}

/**
 * Drops a test database
 */
async function dropTestDb(dbName: string): Promise<void> {
  const client = new Client({ ...POSTGRES_CONFIG, database: "postgres" });
  await client.connect();
  try {
    await client.query(`DROP DATABASE IF EXISTS "${dbName}" WITH (FORCE)`);
  } finally {
    await client.end();
  }
}

/**
 * Creates a pool connected to a test database
 */
function createPool(dbName: string): Pool {
  return new Pool({
    ...POSTGRES_CONFIG,
    database: dbName,
    max: 1,
  });
}

/**
 * Builds the run context that `createContext` would build for a pool. These
 * tests call `resolveScript` directly, so they have to supply it themselves.
 */
function createContext(pool: Pool) {
  return {
    pool,
    viewValidation: { migrationAttempted: false, migrationFailed: false },
  };
}

/**
 * Sets up a test scripts directory with sample migrations
 */
function setupTestScripts(
  scriptsDir: string,
  scripts: Record<string, string>
): void {
  mkdirSync(scriptsDir, { recursive: true });
  for (const [name, content] of Object.entries(scripts)) {
    writeFileSync(path.join(scriptsDir, name), content);
  }
}

/**
 * Checks if Docker is available
 */
async function isDockerAvailable(): Promise<boolean> {
  try {
    await execAsync("docker info");
    return true;
  } catch {
    return false;
  }
}

// =============================================================================
// Test Suite C: E2E Tests for Postgres Snapshot Generation
// =============================================================================

describe("Postgres Snapshot E2E Tests", { skip: false }, () => {
  let testDir: string;
  let scriptsDir: string;
  let dbName: string;
  let dockerAvailable: boolean;

  before(async () => {
    dockerAvailable = await isDockerAvailable();
    if (!dockerAvailable) {
      console.log("⚠️  Docker not available, skipping snapshot generation tests");
    }
  });

  beforeEach(async () => {
    testDir = path.join(
      tmpdir(),
      `migrator-pg-test-${Date.now()}-${Math.random().toString(36).slice(2)}`
    );
    scriptsDir = path.join(testDir, "scripts");
    dbName = uniqueDbName();
    mkdirSync(testDir, { recursive: true });
  });

  afterEach(async () => {
    rmSync(testDir, { recursive: true, force: true });
    await dropTestDb(dbName).catch(() => {});
  });

  // ---------------------------------------------------------------------------
  // C1: Snapshot Generation Tests
  // ---------------------------------------------------------------------------
  describe("Snapshot Generation", { skip: !isDockerAvailable }, () => {
    it("C1-4: applies all scripts to ephemeral database and captures state", async () => {
      if (!dockerAvailable) return;

      setupTestScripts(scriptsDir, {
        "2024.02.01T10.00.00.create-users.sql": `
          BEGIN;
          CREATE TABLE users (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL
          );
          COMMIT;
        `,
        "2024.02.02T10.00.00.add-email.sql": `
          BEGIN;
          ALTER TABLE users ADD COLUMN email TEXT;
          COMMIT;
        `,
        "2024.02.03T10.00.00.seed-data.seed.local-dev.sql": `
          BEGIN;
          INSERT INTO users (name, email) VALUES ('test-user', 'test@example.com');
          COMMIT;
        `,
      });

      const dbConfig = makePostgresDatabaseConfig({
        defaultScriptFormat: "sql",
        scriptsDirectory: scriptsDir,
        driverOpts: {
          "local-dev": { ...POSTGRES_CONFIG, database: dbName },
        },
        snapshot: {
          postgresVersion: PG_VERSION,
          includeOwnership: false,
          includePrivileges: false,
          includeRoles: false,
        },
      });

      const scripts = [
        { name: "2024.02.01T10.00.00.create-users.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.create-users.sql") },
        { name: "2024.02.02T10.00.00.add-email.sql", path: path.join(scriptsDir, "2024.02.02T10.00.00.add-email.sql") },
        { name: "2024.02.03T10.00.00.seed-data.seed.local-dev.sql", path: path.join(scriptsDir, "2024.02.03T10.00.00.seed-data.seed.local-dev.sql") },
      ];

      const result = await dbConfig.generateSnapshot!(scripts, "local-dev");

      // Verify snapshot contains table definition
      assert.ok(result.migrationScriptContent.includes("CREATE TABLE"),
        "Schema should contain CREATE TABLE");
      assert.ok(result.migrationScriptContent.includes("users"),
        "Schema should contain users table");
      assert.ok(result.migrationScriptContent.includes("email"),
        "Schema should contain email column (from second migration)");

      // Verify snapshot contains the seeded data
      assert.ok(
        result.migrationScriptContent.includes("COPY") ||
          result.migrationScriptContent.includes("test-user"),
        "Data should contain seeded data",
      );

      assert.equal(result.format, "sql");
    });

    it("C1-5 & C1-6: schema dump excludes data, data dump excludes schema", async () => {
      if (!dockerAvailable) return;

      setupTestScripts(scriptsDir, {
        "2024.02.01T10.00.00.create-table.sql": `
          BEGIN;
          CREATE TABLE items (id SERIAL PRIMARY KEY, value TEXT);
          COMMIT;
        `,
        "2024.02.02T10.00.00.seed.seed.local-dev.sql": `
          BEGIN;
          INSERT INTO items (value) VALUES ('item1'), ('item2'), ('item3');
          COMMIT;
        `,
      });

      const dbConfig = makePostgresDatabaseConfig({
        defaultScriptFormat: "sql",
        scriptsDirectory: scriptsDir,
        driverOpts: {
          "local-dev": { ...POSTGRES_CONFIG, database: dbName },
        },
        snapshot: {
          postgresVersion: PG_VERSION,
          includeOwnership: false,
          includePrivileges: false,
          includeRoles: false,
        },
      });

      const scripts = [
        { name: "2024.02.01T10.00.00.create-table.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.create-table.sql") },
        { name: "2024.02.02T10.00.00.seed.seed.local-dev.sql", path: path.join(scriptsDir, "2024.02.02T10.00.00.seed.seed.local-dev.sql") },
      ];

      const result = await dbConfig.generateSnapshot!(scripts, "local-dev");

      const content = result.migrationScriptContent;
      const parts = content.split("\n\n-- SNAPSHOT MIGRATION");
      const schemaPart = parts[0] ?? "";

      assert.ok(content.includes("CREATE TABLE"), "Schema should have CREATE TABLE");
      assert.ok(!schemaPart.includes("item1"), "Schema should NOT contain data values");
      assert.ok(!schemaPart.includes("INSERT"), "Schema should NOT contain INSERT statements");
      assert.ok(content.includes("COPY") || content.includes("items"),
        "Data should reference the items table");
    });

    it("C1-9 & C1-10: ownership and privileges flags work correctly", async () => {
      if (!dockerAvailable) return;

      setupTestScripts(scriptsDir, {
        "2024.02.01T10.00.00.create-table.sql": `
          BEGIN;
          CREATE TABLE test_table (id SERIAL PRIMARY KEY);
          COMMIT;
        `,
      });

      // Test with ownership/privileges disabled
      const dbConfigNoOwner = makePostgresDatabaseConfig({
        defaultScriptFormat: "sql",
        scriptsDirectory: scriptsDir,
        driverOpts: {
          "local-dev": { ...POSTGRES_CONFIG, database: dbName },
        },
        snapshot: {
          postgresVersion: PG_VERSION,
          includeOwnership: false,
          includePrivileges: false,
          includeRoles: false,
        },
      });

      const scripts = [
        { name: "2024.02.01T10.00.00.create-table.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.create-table.sql") },
      ];

      const resultNoOwner = await dbConfigNoOwner.generateSnapshot!(
        scripts,
        "local-dev",
      );

      assert.ok(
        !resultNoOwner.migrationScriptContent.includes("OWNER TO"),
        "Should not have OWNER TO when includeOwnership=false",
      );
      assert.ok(
        !resultNoOwner.migrationScriptContent.includes("GRANT"),
        "Should not have GRANT when includePrivileges=false",
      );
    });

    it("C1-11: generated SQL is wrapped in transaction", async () => {
      if (!dockerAvailable) return;

      setupTestScripts(scriptsDir, {
        "2024.02.01T10.00.00.create-table.sql": `
          BEGIN;
          CREATE TABLE tx_test (id SERIAL PRIMARY KEY);
          COMMIT;
        `,
      });

      const dbConfig = makePostgresDatabaseConfig({
        defaultScriptFormat: "sql",
        scriptsDirectory: scriptsDir,
        driverOpts: {
          "local-dev": { ...POSTGRES_CONFIG, database: dbName },
        },
        snapshot: {
          postgresVersion: PG_VERSION,
          includeRoles: false,
        },
      });

      const scripts = [
        { name: "2024.02.01T10.00.00.create-table.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.create-table.sql") },
      ];

      const result = await dbConfig.generateSnapshot!(scripts, "local-dev");

      assert.ok(result.migrationScriptContent.includes("BEGIN"));
      assert.ok(result.migrationScriptContent.includes("COMMIT"));
    });

    it("C1-12: header comment lists all scripts", async () => {
      if (!dockerAvailable) return;

      setupTestScripts(scriptsDir, {
        "2024.02.01T10.00.00.first.sql": `
          BEGIN;
          CREATE TABLE t1 (id SERIAL PRIMARY KEY);
          COMMIT;
        `,
        "2024.02.02T10.00.00.second.sql": `
          BEGIN;
          CREATE TABLE t2 (id SERIAL PRIMARY KEY);
          COMMIT;
        `,
      });

      const dbConfig = makePostgresDatabaseConfig({
        defaultScriptFormat: "sql",
        scriptsDirectory: scriptsDir,
        driverOpts: {
          "local-dev": { ...POSTGRES_CONFIG, database: dbName },
        },
        snapshot: {
          postgresVersion: PG_VERSION,
          includeRoles: false,
        },
      });

      const scripts = [
        { name: "2024.02.01T10.00.00.first.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.first.sql") },
        { name: "2024.02.02T10.00.00.second.sql", path: path.join(scriptsDir, "2024.02.02T10.00.00.second.sql") },
      ];

      const result = await dbConfig.generateSnapshot!(scripts, "local-dev");

      assert.ok(result.migrationScriptContent.includes("SNAPSHOT"));
      assert.ok(
        result.migrationScriptContent.includes("2024.02.01T10.00.00.first.sql"),
      );
      assert.ok(
        result.migrationScriptContent.includes("2024.02.02T10.00.00.second.sql"),
      );
    });

    it("C1-14: format is sql", async () => {
      if (!dockerAvailable) return;

      setupTestScripts(scriptsDir, {
        "2024.02.01T10.00.00.test.sql": `
          BEGIN;
          CREATE TABLE fmt_test (id SERIAL PRIMARY KEY);
          COMMIT;
        `,
      });

      const dbConfig = makePostgresDatabaseConfig({
        defaultScriptFormat: "sql",
        scriptsDirectory: scriptsDir,
        driverOpts: {
          "local-dev": { ...POSTGRES_CONFIG, database: dbName },
        },
        snapshot: {
          postgresVersion: PG_VERSION,
          includeRoles: false,
        },
      });

      const scripts = [
        { name: "2024.02.01T10.00.00.test.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.test.sql") },
      ];

      const result = await dbConfig.generateSnapshot!(scripts, "local-dev");

      assert.equal(result.format, "sql");
    });
  });

  // ---------------------------------------------------------------------------
  // C2: Snapshot Application Tests
  // ---------------------------------------------------------------------------
  describe("Snapshot Application", () => {
    it("C2-4: snapshot produces same state as original scripts", async () => {
      if (!dockerAvailable) return;

      // Create two databases - one with original scripts, one with snapshot
      const originalDbName = uniqueDbName();
      const snapshotDbName = uniqueDbName();
      let originalPool: Pool | null = null;
      let snapshotPool: Pool | null = null;

      try {
        await createTestDb(originalDbName);
        await createTestDb(snapshotDbName);

        setupTestScripts(scriptsDir, {
          "2024.02.01T10.00.00.create-users.sql": `
            BEGIN;
            CREATE TABLE users (
              id SERIAL PRIMARY KEY,
              name TEXT NOT NULL,
              created_at TIMESTAMP DEFAULT NOW()
            );
            COMMIT;
          `,
          "2024.02.02T10.00.00.add-email.sql": `
            BEGIN;
            ALTER TABLE users ADD COLUMN email TEXT UNIQUE;
            CREATE INDEX idx_users_email ON users(email);
            COMMIT;
          `,
          "2024.02.03T10.00.00.seed.seed.local-dev.sql": `
            BEGIN;
            INSERT INTO users (name, email) VALUES 
              ('Alice', 'alice@example.com'),
              ('Bob', 'bob@example.com');
            COMMIT;
          `,
        });

        // Apply original scripts to originalDb
        originalPool = createPool(originalDbName);
        const dbConfig = makePostgresDatabaseConfig({
          defaultScriptFormat: "sql",
          scriptsDirectory: scriptsDir,
          driverOpts: {
            "local-dev": { ...POSTGRES_CONFIG, database: originalDbName },
          },
          snapshot: {
            postgresVersion: PG_VERSION,
            includeOwnership: false,
            includePrivileges: false,
            includeRoles: false,
          },
        });

        const scripts = [
          { name: "2024.02.01T10.00.00.create-users.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.create-users.sql") },
          { name: "2024.02.02T10.00.00.add-email.sql", path: path.join(scriptsDir, "2024.02.02T10.00.00.add-email.sql") },
          { name: "2024.02.03T10.00.00.seed.seed.local-dev.sql", path: path.join(scriptsDir, "2024.02.03T10.00.00.seed.seed.local-dev.sql") },
        ];

        // Apply to original db
        for (const script of scripts) {
          const runnable = dbConfig.resolveScript({
            name: script.name,
            path: script.path,
            context: createContext(originalPool),
          });
          await runnable.up({ name: script.name, path: script.path, context: createContext(originalPool) });
        }

        const snapshot = await dbConfig.generateSnapshot!(scripts, "local-dev");

        const { execSync } = await import("child_process");
        const psqlArgs = `-h ${POSTGRES_CONFIG.host} -p ${POSTGRES_CONFIG.port} -U ${POSTGRES_CONFIG.user} -v ON_ERROR_STOP=1`;

        execSync(`psql ${psqlArgs} -d ${snapshotDbName}`, {
          input: snapshot.migrationScriptContent,
          env: { ...process.env, PGPASSWORD: POSTGRES_CONFIG.password },
          stdio: ["pipe", "pipe", "pipe"],
        });

        // Now create pools for comparison
        snapshotPool = createPool(snapshotDbName);

        // Compare states
        // 1. Check tables exist
        const originalTables = await originalPool.query(`
          SELECT table_name FROM information_schema.tables 
          WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
          ORDER BY table_name
        `);
        const snapshotTables = await snapshotPool.query(`
          SELECT table_name FROM information_schema.tables 
          WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
          ORDER BY table_name
        `);
        assert.deepEqual(
          originalTables.rows.map((r) => r.table_name),
          snapshotTables.rows.map((r) => r.table_name),
          "Tables should match"
        );

        // 2. Check columns
        const originalColumns = await originalPool.query(`
          SELECT table_name, column_name, data_type 
          FROM information_schema.columns 
          WHERE table_schema = 'public'
          ORDER BY table_name, column_name
        `);
        const snapshotColumns = await snapshotPool.query(`
          SELECT table_name, column_name, data_type 
          FROM information_schema.columns 
          WHERE table_schema = 'public'
          ORDER BY table_name, column_name
        `);
        assert.deepEqual(
          originalColumns.rows,
          snapshotColumns.rows,
          "Columns should match"
        );

        // 3. Check data
        const originalData = await originalPool.query(`
          SELECT name, email FROM users ORDER BY name
        `);
        const snapshotData = await snapshotPool.query(`
          SELECT name, email FROM users ORDER BY name
        `);
        assert.deepEqual(
          originalData.rows,
          snapshotData.rows,
          "Data should match"
        );

        // 4. Check indexes
        const originalIndexes = await originalPool.query(`
          SELECT indexname FROM pg_indexes 
          WHERE schemaname = 'public'
          ORDER BY indexname
        `);
        const snapshotIndexes = await snapshotPool.query(`
          SELECT indexname FROM pg_indexes 
          WHERE schemaname = 'public'
          ORDER BY indexname
        `);
        assert.deepEqual(
          originalIndexes.rows.map((r) => r.indexname),
          snapshotIndexes.rows.map((r) => r.indexname),
          "Indexes should match"
        );
      } finally {
        // Close pools before dropping databases
        if (originalPool) await originalPool.end();
        if (snapshotPool) await snapshotPool.end();
        
        // Small delay to ensure connections are fully closed
        await new Promise(resolve => setTimeout(resolve, 100));
        
        await dropTestDb(originalDbName).catch(() => {});
        await dropTestDb(snapshotDbName).catch(() => {});
      }
    });

    it("C2-5: snapshot scripts can be applied via resolveScript (psql path)", async () => {
      if (!dockerAvailable) return;

      // This test verifies that the resolveScript function correctly identifies
      // snapshot scripts and applies them via psql (which handles COPY statements)
      
      setupTestScripts(scriptsDir, {
        "2024.02.01T10.00.00.create-items.sql": `
          BEGIN;
          CREATE TABLE items (id SERIAL PRIMARY KEY, name TEXT NOT NULL);
          COMMIT;
        `,
        "2024.02.02T10.00.00.seed.seed.local-dev.sql": `
          BEGIN;
          INSERT INTO items (name) VALUES ('apple'), ('banana'), ('cherry');
          COMMIT;
        `,
      });

      const dbConfig = makePostgresDatabaseConfig({
        defaultScriptFormat: "sql",
        scriptsDirectory: scriptsDir,
        driverOpts: {
          "local-dev": { ...POSTGRES_CONFIG, database: dbName },
        },
        snapshot: {
          postgresVersion: PG_VERSION,
          includeOwnership: false,
          includePrivileges: false,
          includeRoles: false,
        },
      });

      const scripts = [
        { name: "2024.02.01T10.00.00.create-items.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.create-items.sql") },
        { name: "2024.02.02T10.00.00.seed.seed.local-dev.sql", path: path.join(scriptsDir, "2024.02.02T10.00.00.seed.seed.local-dev.sql") },
      ];

      const snapshot = await dbConfig.generateSnapshot!(scripts, "local-dev");

      const snapshotName = "2024.02.03T10.00.00.snapshot.local-dev.sql";
      const snapshotPath = path.join(scriptsDir, snapshotName);
      writeFileSync(snapshotPath, snapshot.migrationScriptContent);

      await createTestDb(dbName);
      const pool = createPool(dbName);

      try {
        const runnable = dbConfig.resolveScript({
          name: snapshotName,
          path: snapshotPath,
          context: createContext(pool),
        });
        await runnable.up({
          name: snapshotName,
          path: snapshotPath,
          context: createContext(pool),
        });

        // Verify the state is correct
        const result = await pool.query("SELECT name FROM items ORDER BY name");
        assert.equal(result.rows.length, 3);
        assert.deepEqual(
          result.rows.map(r => r.name),
          ["apple", "banana", "cherry"]
        );

        // Verify the table structure
        const columns = await pool.query(`
          SELECT column_name FROM information_schema.columns 
          WHERE table_name = 'items' ORDER BY ordinal_position
        `);
        assert.deepEqual(
          columns.rows.map(r => r.column_name),
          ["id", "name"]
        );
      } finally {
        await pool.end();
        await new Promise(resolve => setTimeout(resolve, 100));
        await dropTestDb(dbName).catch(() => {});
      }
    });
  });

  // ---------------------------------------------------------------------------
  // C3: Full Integration Tests
  // ---------------------------------------------------------------------------
  describe("Full Integration", () => {
    it("C3-1: complete snapshot workflow produces correct final state", async () => {
      if (!dockerAvailable) return;

      setupTestScripts(scriptsDir, {
        "2024.02.01T10.00.00.init.sql": `
          BEGIN;
          CREATE TABLE config (key TEXT PRIMARY KEY, value TEXT);
          INSERT INTO config (key, value) VALUES ('version', '1.0');
          COMMIT;
        `,
      });

      const dbConfig = makePostgresDatabaseConfig({
        defaultScriptFormat: "sql",
        scriptsDirectory: scriptsDir,
        driverOpts: {
          "local-dev": { ...POSTGRES_CONFIG, database: dbName },
        },
        snapshot: {
          postgresVersion: PG_VERSION,
          includeOwnership: false,
          includePrivileges: false,
          includeRoles: false,
        },
      });

      const scripts = [
        { name: "2024.02.01T10.00.00.init.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.init.sql") },
      ];

      const snapshot = await dbConfig.generateSnapshot!(scripts, "local-dev");

      await createTestDb(dbName);

      const { execSync } = await import("child_process");
      const psqlArgs = `-h ${POSTGRES_CONFIG.host} -p ${POSTGRES_CONFIG.port} -U ${POSTGRES_CONFIG.user} -v ON_ERROR_STOP=1 -d ${dbName}`;

      execSync(`psql ${psqlArgs}`, {
        input: snapshot.migrationScriptContent,
        env: { ...process.env, PGPASSWORD: POSTGRES_CONFIG.password },
        stdio: ["pipe", "pipe", "pipe"],
      });

      // Verify state
      const pool = createPool(dbName);
      try {
        const result = await pool.query("SELECT * FROM config");
        assert.equal(result.rows.length, 1);
        assert.equal(result.rows[0].key, "version");
        assert.equal(result.rows[0].value, "1.0");
      } finally {
        await pool.end();
      }
    });

    it("C3-2: multi-environment workflow shares schema but has env-specific seeds", async () => {
      if (!dockerAvailable) return;

      // This test reflects the actual snapshot workflow:
      // - One schema snapshot is shared across all environments
      // - Each environment gets its own seed snapshot with env-specific data
      // - Applying schema + env-specific seed produces correct env-specific state

      const localDevDbName = uniqueDbName();
      const stagingDbName = uniqueDbName();
      let localDevPool: Pool | null = null;
      let stagingPool: Pool | null = null;

      try {
        setupTestScripts(scriptsDir, {
          "2024.02.01T10.00.00.create-settings.sql": `
            BEGIN;
            CREATE TABLE settings (name TEXT PRIMARY KEY, value TEXT);
            COMMIT;
          `,
          "2024.02.02T10.00.00.seed.seed.local-dev.sql": `
            BEGIN;
            INSERT INTO settings (name, value) VALUES ('env', 'local-dev'), ('debug', 'true');
            COMMIT;
          `,
          "2024.02.02T10.00.00.seed.seed.staging.sql": `
            BEGIN;
            INSERT INTO settings (name, value) VALUES ('env', 'staging'), ('debug', 'false');
            COMMIT;
          `,
        });

        const dbConfig = makePostgresDatabaseConfig({
          defaultScriptFormat: "sql",
          scriptsDirectory: scriptsDir,
          driverOpts: {
            "local-dev": { ...POSTGRES_CONFIG, database: localDevDbName },
            staging: { ...POSTGRES_CONFIG, database: stagingDbName },
          },
          snapshot: {
            postgresVersion: PG_VERSION,
            includeOwnership: false,
            includePrivileges: false,
            includeRoles: false,
          },
        });

        // In the real workflow, we generate ONE schema snapshot (env doesn't matter for schema)
        // and ONE seed snapshot PER environment
        const schemaScripts = [
          { name: "2024.02.01T10.00.00.create-settings.sql", path: path.join(scriptsDir, "2024.02.01T10.00.00.create-settings.sql") },
        ];

        const localDevScripts = [
          ...schemaScripts,
          { name: "2024.02.02T10.00.00.seed.seed.local-dev.sql", path: path.join(scriptsDir, "2024.02.02T10.00.00.seed.seed.local-dev.sql") },
        ];

        const stagingScripts = [
          ...schemaScripts,
          { name: "2024.02.02T10.00.00.seed.seed.staging.sql", path: path.join(scriptsDir, "2024.02.02T10.00.00.seed.seed.staging.sql") },
        ];

        const localDevSnapshot = await dbConfig.generateSnapshot!(
          localDevScripts,
          "local-dev",
        );
        const stagingSnapshot = await dbConfig.generateSnapshot!(
          stagingScripts,
          "staging",
        );

        assert.ok(localDevSnapshot.migrationScriptContent.includes("settings"));
        assert.ok(stagingSnapshot.migrationScriptContent.includes("settings"));

        const localDevSnapshotName =
          "2024.02.03T10.00.00.snapshot.local-dev.sql";
        const stagingSnapshotName =
          "2024.02.03T10.00.00.snapshot.staging.sql";
        const localDevSnapshotPath = path.join(
          scriptsDir,
          localDevSnapshotName,
        );
        const stagingSnapshotPath = path.join(
          scriptsDir,
          stagingSnapshotName,
        );

        writeFileSync(
          localDevSnapshotPath,
          localDevSnapshot.migrationScriptContent,
        );
        writeFileSync(
          stagingSnapshotPath,
          stagingSnapshot.migrationScriptContent,
        );

        await createTestDb(localDevDbName);
        await createTestDb(stagingDbName);

        localDevPool = createPool(localDevDbName);
        stagingPool = createPool(stagingDbName);

        const localDevRunnable = dbConfig.resolveScript({
          name: localDevSnapshotName,
          path: localDevSnapshotPath,
          context: createContext(localDevPool),
        });
        await localDevRunnable.up({
          name: localDevSnapshotName,
          path: localDevSnapshotPath,
          context: createContext(localDevPool),
        });

        const stagingRunnable = dbConfig.resolveScript({
          name: stagingSnapshotName,
          path: stagingSnapshotPath,
          context: createContext(stagingPool),
        });
        await stagingRunnable.up({
          name: stagingSnapshotName,
          path: stagingSnapshotPath,
          context: createContext(stagingPool),
        });

        // Verify databases have different env-specific data
        const localDevResult = await localDevPool.query("SELECT name, value FROM settings ORDER BY name");
        const stagingResult = await stagingPool.query("SELECT name, value FROM settings ORDER BY name");

        // Both should have same structure
        assert.equal(localDevResult.rows.length, 2);
        assert.equal(stagingResult.rows.length, 2);

        // But different data
        const localDevData = Object.fromEntries(localDevResult.rows.map(r => [r.name, r.value]));
        const stagingData = Object.fromEntries(stagingResult.rows.map(r => [r.name, r.value]));

        assert.equal(localDevData.env, "local-dev");
        assert.equal(localDevData.debug, "true");

        assert.equal(stagingData.env, "staging");
        assert.equal(stagingData.debug, "false");
      } finally {
        if (localDevPool) await localDevPool.end();
        if (stagingPool) await stagingPool.end();
        await new Promise(resolve => setTimeout(resolve, 100));
        await dropTestDb(localDevDbName).catch(() => {});
        await dropTestDb(stagingDbName).catch(() => {});
      }
    });
  });
});
