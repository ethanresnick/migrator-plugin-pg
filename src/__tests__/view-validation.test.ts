import { mkdtempSync, writeFileSync } from "fs";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { tmpdir } from "os";
import path from "path";
import type { Pool } from "pg";

import { makePostgresDatabaseConfig } from "../makePostgresDatabaseConfig.js";

/**
 * These tests exercise when the plugin validates views, so they only need a
 * pool that records the SQL it's asked to run. They deliberately do not need a
 * real Postgres; the queries themselves are covered by the e2e tests.
 */

const viewListQueryMarker = "information_schema.views";
const failingScriptMarker = "SELECT broken";

function isViewListQuery(sql: string): boolean {
  return sql.includes(viewListQueryMarker);
}

function makeStubPool(opts: { viewValidationFails?: boolean } = {}) {
  const queries: string[] = [];
  let endCount = 0;

  async function query(sql: string) {
    queries.push(sql);

    if (isViewListQuery(sql)) {
      if (opts.viewValidationFails) {
        throw new Error("relation referenced by view no longer exists");
      }

      // One view, so a validation pass also issues a SELECT against it.
      return { rows: [{ schemaName: "public", viewName: "a_view" }] };
    }

    if (sql.includes(failingScriptMarker)) {
      throw new Error("script failed");
    }

    return { rows: [] };
  }

  const pool = {
    query,
    async connect() {
      return { query, async release() {} };
    },
    async end() {
      endCount += 1;
    },
  };

  return {
    pool: pool as unknown as Pool,
    queries,
    viewListQueryCount: () => queries.filter(isViewListQuery).length,
    endCount: () => endCount,
  };
}

/**
 * Writes `sql` to a script file and returns the params `resolveScript` needs.
 */
function writeScript(name: string, sql: string) {
  const scriptsDirectory = mkdtempSync(path.join(tmpdir(), "migrator-views-"));
  const scriptPath = path.join(scriptsDirectory, name);
  writeFileSync(scriptPath, sql, "utf8");
  return { name, path: scriptPath, scriptsDirectory };
}

function makeConfig(scriptsDirectory: string) {
  return makePostgresDatabaseConfig({
    defaultScriptFormat: "sql",
    scriptsDirectory,
    driverOpts: {
      // Never connected to: every test swaps in a stub pool below.
      "local-dev": { database: "unused" },
    },
  });
}

/**
 * Builds a context the way the config does, then swaps in a stub pool so the
 * real pool is never used. Going through `createContext` keeps the initial
 * view-validation state under test.
 */
async function createStubbedContext(
  config: ReturnType<typeof makeConfig>,
  stubPool: Pool,
) {
  return { ...(await config.createContext("local-dev")), pool: stubPool };
}

/** Runs `fn` with `console.error` captured, so a logged error is assertable. */
async function captureConsoleError(fn: () => Promise<void>) {
  const logged: unknown[][] = [];
  const original = console.error;
  console.error = (...args: unknown[]) => {
    logged.push(args);
  };

  try {
    await fn();
  } finally {
    console.error = original;
  }

  return logged;
}

describe("view validation", () => {
  it("does not validate views when the run applied no scripts", async () => {
    const stub = makeStubPool();
    const config = makeConfig(tmpdir());

    await config.destroyContext(await createStubbedContext(config, stub.pool));

    assert.deepEqual(stub.queries, []);
    assert.equal(stub.endCount(), 1);
  });

  it("validates views once for the whole run, not once per script", async () => {
    const stub = makeStubPool();
    const first = writeScript(
      "2024.01.01T10.00.00.first.sql",
      "SELECT 'first'",
    );
    const second = writeScript(
      "2024.01.02T10.00.00.second.sql",
      "SELECT 'second'",
    );
    const config = makeConfig(first.scriptsDirectory);
    const context = await createStubbedContext(config, stub.pool);

    for (const script of [first, second]) {
      const params = { name: script.name, path: script.path, context };
      await config.resolveScript(params).up(params);
    }

    assert.equal(stub.viewListQueryCount(), 0, "no validation mid-run");

    await config.destroyContext(context);

    assert.equal(stub.viewListQueryCount(), 1);
    // The listed view is selected from as well.
    assert.ok(stub.queries.some((sql) => sql.includes('"public"."a_view"')));
  });

  it("validates views after a rollback", async () => {
    const stub = makeStubPool();
    const script = writeScript(
      "2024.01.01T10.00.00.reversible.cjs",
      "module.exports = { async up() {}, async down() {} };",
    );
    const config = makeConfig(script.scriptsDirectory);
    const context = await createStubbedContext(config, stub.pool);
    const params = { name: script.name, path: script.path, context };

    const runnable = config.resolveScript(params);
    assert.ok(runnable.down, "the cjs script should be reversible");
    await runnable.down(params);
    await config.destroyContext(context);

    assert.equal(stub.viewListQueryCount(), 1);
  });

  it("fails the run when validation fails after a successful script", async () => {
    const stub = makeStubPool({ viewValidationFails: true });
    const script = writeScript("2024.01.01T10.00.00.ok.sql", "SELECT 'ok'");
    const config = makeConfig(script.scriptsDirectory);
    const context = await createStubbedContext(config, stub.pool);
    const params = { name: script.name, path: script.path, context };

    await config.resolveScript(params).up(params);

    await assert.rejects(
      () => config.destroyContext(context),
      /relation referenced by view no longer exists/,
    );
    assert.equal(stub.endCount(), 1, "the pool is closed even so");
  });

  it("reports, but does not throw, a validation failure after a failed script", async () => {
    const stub = makeStubPool({ viewValidationFails: true });
    const script = writeScript(
      "2024.01.01T10.00.00.broken.sql",
      `${failingScriptMarker} FROM nowhere`,
    );
    const config = makeConfig(script.scriptsDirectory);
    const context = await createStubbedContext(config, stub.pool);
    const params = { name: script.name, path: script.path, context };

    await assert.rejects(
      () => config.resolveScript(params).up(params),
      /script failed/,
    );

    // The script's error is the one the migrator reports, so destroyContext
    // must not replace it with the validation error it caused.
    const logged = await captureConsoleError(() =>
      config.destroyContext(context),
    );

    assert.equal(logged.length, 1);
    assert.ok(
      String(logged[0]?.[0]).includes("view validation also failed"),
      "the validation failure is still reported",
    );
    assert.equal(stub.endCount(), 1);
  });
});
