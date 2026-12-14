import { randomUUID } from "node:crypto";
import { fork } from "node:child_process";
import { once } from "node:events";
import assert from "node:assert/strict";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Cargo } from "../cargo";
import { createClient } from "@clickhouse/client";

async function main() {
  const client = createClient({ url: process.env.CARGO_TEST_URL });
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
    await client.close();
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
    const ids = new Set<string>();
    for (const name of names) {
      assert(name.endsWith(".pending.jsonl"));
      ids.add(JSON.parse(await fs.readFile(path.join(folder, name), "utf8")).id);
    }
    assert.equal(ids.size, 40);
    console.log("Verified 40 unique flushed rows across four processes");
    if (process.env.CARGO_TEST_URL) {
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
        assert.deepEqual(await fs.readdir(folder), []);
        console.log("Four competing uploaders inserted every ID exactly once in this run");
      } finally {
        await client.command({ query: `DROP TABLE ${nameOfTable}` });
      }
    }
  } finally {
    await client.close();
    await fs.rm(folder, { recursive: true, force: true });
  }
}
void main();
