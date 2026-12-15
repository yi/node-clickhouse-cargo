import { randomUUID } from "node:crypto";
import { fork } from "node:child_process";
import { once } from "node:events";
import assert from "node:assert/strict";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import debug from "debug";
import { Cargo } from "../cargo";
import { getClickhouseClient, close } from "../index";

const debuglog = debug("chcargo:test:05");

/** Print every file in a folder with its content, so the persisted JSONL rows
 * can be inspected in the test log. */
async function dumpFolder(dir: string, when: string) {
  const names = (await fs.readdir(dir)).sort();
  if (!names.length) {
    debuglog(`[${when}] ${dir} is empty`);
    return;
  }
  for (const name of names) {
    const content = await fs.readFile(path.join(dir, name), "utf8");
    debuglog(`[${when}] ${name} >>>\n${content}`);
  }
}

async function main() {
  // Relies on the auto-init from CLICKHOUSE_CARGO_PROFILE, which forked
  // workers inherit along with the environment.
  const client = getClickhouseClient()!;
  const [, , dir, worker, table] = process.argv;
  if (dir) {
    const cargo = new Cargo(table, { pathToCargoFolder: dir }, client);
    if (worker === "upload") await cargo.commitToClickhouseDB();
    else
      for (let i = 0; i < 10; i++) {
        cargo.pushRow({ id: worker + "-" + i });
        await cargo.flushToFile(true);
      }
    await cargo.close();
    await close();
    return;
  }
  const folder = await fs.mkdtemp(path.join(os.tmpdir(), "cargo-workers-"));
  const nameOfTable = "cargo_" + randomUUID().replace(/-/g, "");
  try {
    const results = await Promise.all(
      Array.from({ length: 4 }, async (_, i) =>
        once(fork(__filename, [folder, String(i), nameOfTable]), "exit"),
      ),
    );
    assert(results.every(([code]) => code === 0));
    const names = await fs.readdir(folder);
    assert.equal(names.length, 40);
    await dumpFolder(folder, "four workers flushed, before upload");
    const ids = new Set<string>();
    for (const name of names) {
      assert(name.endsWith(".pending.jsonl"));
      ids.add(JSON.parse(await fs.readFile(path.join(folder, name), "utf8")).id);
    }
    assert.equal(ids.size, 40);
    console.log("Verified 40 unique flushed rows across four processes");
    if (process.env.CLICKHOUSE_CARGO_PROFILE) {
      await client.command({ query: `CREATE TABLE ${nameOfTable} (id String) ENGINE=Memory` });
      try {
        const uploads = await Promise.all(
          Array.from({ length: 4 }, () =>
            once(fork(__filename, [folder, "upload", nameOfTable]), "exit"),
          ),
        );
        assert(uploads.every(([code]) => code === 0));
        const result = await client.query({
          query: `SELECT id FROM ${nameOfTable}`,
          format: "JSONEachRow",
        });
        const rows = await result.json<{ id: string }>();
        assert.equal(rows.length, 40);
        assert.deepEqual(new Set(rows.map((r) => r.id)), ids);
        debuglog(
          `[competing uploaders] rows inserted into ClickHouse >>>\n${rows
            .map((r) => JSON.stringify(r))
            .sort()
            .join("\n")}`,
        );
        assert.deepEqual(await fs.readdir(folder), []);
        console.log("Four competing uploaders inserted every ID exactly once in this run");
      } finally {
        await client.command({ query: `DROP TABLE ${nameOfTable}` });
      }
    }
  } finally {
    await close();
    await fs.rm(folder, { recursive: true, force: true });
  }
}
void main();
