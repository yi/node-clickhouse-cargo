// Offline streaming benchmark. The first request consumes every row and fails.
const { Cargo } = require("../lib/cargo");
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const assert = require("node:assert/strict");

async function main() {
  const folder = await fs.mkdtemp(path.join(os.tmpdir(), "cargo-bench-"));
  let seen = 0;
  const client = {
    async query() {
      return { json: async () => [{ version: "24.12" }] };
    },
    async insert({ values }) {
      for await (const row of values) {
        assert.equal(row.id, seen++);
      }
      if (fail) throw Error("simulated outage");
    },
  };
  let fail = true;
  try {
    const cargo = new Cargo("bench", { pathToCargoFolder: folder }, client);
    for (let id = 0; id < 100000; id++) {
      cargo.pushRow({ id, text: "x".repeat(128) });
      if (id % 1000 === 999) await cargo.flushToFile(true);
    }
    for (const stage of ["cold", "retry"]) {
      seen = 0;
      const t = performance.now();
      if (fail) await assert.rejects(cargo.commitToClickhouseDB(), /simulated outage/);
      else await cargo.commitToClickhouseDB();
      assert.equal(seen, 100000);
      console.log(stage, seen, "rows", Math.round(performance.now() - t), "ms");
      fail = false;
    }
    assert.deepEqual(await fs.readdir(folder), []);
  } finally {
    await fs.rm(folder, { recursive: true, force: true });
  }
}
void main();
