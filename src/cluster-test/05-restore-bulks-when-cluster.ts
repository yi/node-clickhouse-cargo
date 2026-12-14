import { fork } from "node:child_process";
import { once } from "node:events";
import assert from "node:assert/strict";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Cargo } from "../cargo";
import { createClient } from "@clickhouse/client";

async function main() {
  const client = createClient();
  const [, , dir, worker] = process.argv;
  if (dir) {
    const cargo = new Cargo("test", { pathToCargoFolder: dir }, client);
    for (let i = 0; i < 10; i++) {
      cargo.pushRow({ id: worker + "-" + i });
      await cargo.flushToFile(true);
    }
    await cargo.close();
    await client.close();
    return;
  }
  const folder = await fs.mkdtemp(path.join(os.tmpdir(), "cargo-workers-"));
  try {
    const results = await Promise.all(
      Array.from({ length: 4 }, async (_, i) =>
        once(fork(__filename, [folder, String(i)]), "exit"),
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
  } finally {
    await client.close();
    await fs.rm(folder, { recursive: true, force: true });
  }
}
void main();
