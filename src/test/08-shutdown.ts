import { spawnSync } from "node:child_process";
import { strict as assert } from "node:assert";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

for (const signal of ["SIGINT", "SIGTERM"]) {
  it("drains asynchronous writes on " + signal, function () {
    this.timeout(10000);
    const folder = fs.mkdtempSync(path.join(os.tmpdir(), "cargo-stop-"));
    try {
      const child = spawnSync(
        process.execPath,
        [
          "-e",
          `
        const api = require(process.argv[1]);
        api.init({url:"http://127.0.0.1:1",pathToCargoFolder:process.argv[2]});
        const cargo = api.createCargo("events");
        const fs = require("node:fs").promises;
        const write = fs.writeFile;
        fs.writeFile = async (...args) => {
          await new Promise(r => setTimeout(r,100));
          return write(...args);
        };
        cargo.pushRow({id:1});
        void cargo.flushToFile(true);
        cargo.pushRow({id:2});
        process.kill(process.pid, process.argv[3]);
      `,
          require.resolve("../index"),
          folder,
          signal,
        ],
        { timeout: 5000, encoding: "utf8" },
      );
      assert.equal(child.status, 0, child.stderr);
      const ids = fs
        .readdirSync(folder)
        .map((f) => JSON.parse(fs.readFileSync(path.join(folder, f), "utf8")).id);
      assert.deepEqual(ids.sort(), [1, 2]);
    } finally {
      fs.rmSync(folder, { recursive: true, force: true });
    }
  });
}
