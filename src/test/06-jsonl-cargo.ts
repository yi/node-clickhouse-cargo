import assert from "node:assert/strict";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { createClient } from "@clickhouse/client";
import { Cargo } from "../cargo";

// Optional integration suite; creates its own uniquely named Memory table.
const url = process.env.CARGO_TEST_URL;
(url ? describe : describe.skip)("named JSONL recovery", function () {
  const client = createClient({ url });
  const table = "default.cargo_jsonl_" + randomUUID().replace(/-/g, "");
  const payload = '引号 " / 反斜杠 \\ / 实际换行\n第二行';
  let folder: string;
  let cargo: Cargo;

  async function readPending(suffix: string) {
    const names = (await fs.readdir(folder)).filter((n) => n.endsWith(suffix)).sort();
    return (await Promise.all(names.map((n) => fs.readFile(path.join(folder, n), "utf8")))).join(
      "",
    );
  }

  async function createTable() {
    await client.command({
      query: `CREATE TABLE ${table}
      (text String, added UInt8 DEFAULT 42, id UInt64) ENGINE = Memory`,
    });
  }

  beforeEach(async () => {
    folder = await fs.mkdtemp(path.join(os.tmpdir(), "cargo-jsonl-"));
    cargo = new Cargo(
      table,
      { pathToCargoFolder: folder, columns: ["id", "text"], legacyColumns: ["id", "text"] },
      client,
    );
    await createTable();
  });

  afterEach(async () => {
    await client.command({ query: `DROP TABLE IF EXISTS ${table}` });
    await fs.rm(folder, { recursive: true, force: true });
  });

  after(() => client.close());

  async function ids() {
    const result = await client.query({
      query: `SELECT toString(id) AS id FROM ${table} ORDER BY toUInt64(id)`,
      format: "JSONEachRow",
    });
    return (await result.json<{ id: string }>()).map((row) => row.id);
  }

  it("recovers old active and pending arrays alongside named records after columns change", async () => {
    cargo.push(1, payload);
    cargo.pushRow({ text: payload, id: 9007199254740993n });
    assert.throws(() => cargo.push(1));
    cargo.flushSync();
    const lines = (await readPending(".pending.jsonl")).trimEnd().split("\n");
    assert.deepEqual(
      lines.map((line) => JSON.parse(line)),
      [
        { id: 1, text: payload },
        { text: payload, id: "9007199254740993" },
      ],
    );

    await fs.writeFile(cargo.pathToCargoFile, JSON.stringify([2, payload]));
    await fs.writeFile(
      cargo.pathToCargoFile + ".abc_1.nocluster.uncommitted",
      JSON.stringify([3, payload]),
    );
    await cargo.rotateFile();
    await cargo.commitToClickhouseDB();
    assert.deepEqual(await ids(), ["1", "2", "3", "9007199254740993"]);
    const result = await client.query({
      query: `SELECT DISTINCT added, text FROM ${table}`,
      format: "JSONEachRow",
    });
    assert.deepEqual(await result.json(), [{ added: 42, text: payload }]);
    assert.deepEqual(await fs.readdir(folder), []);
  });

  it("keeps unconfigured positional writes separate and coalesces concurrent commits", async () => {
    const compatible = new Cargo(table, { pathToCargoFolder: folder }, client);
    compatible.push(payload, 42, 1);
    compatible.pushRow({ text: payload, id: 2 });
    await compatible.flushToFile(true);
    assert.equal(await readPending(".uncommitted"), JSON.stringify([payload, 42, 1]) + "\n");
    await compatible.rotateFile();
    await Promise.all([compatible.commitToClickhouseDB(), compatible.commitToClickhouseDB()]);
    assert.deepEqual(await ids(), ["1", "2"]);
  });

  it("preserves malformed local files and server-rejected files and commits healthy siblings", async () => {
    const prefix = path.join(folder, "cargo-v2_" + table);
    const badJson = prefix + ".a_1.0.pending.jsonl";
    const badType = prefix + ".b_2.0.pending.jsonl";
    await fs.writeFile(badJson, '{"id":1}\n{"id":');
    await fs.writeFile(badType, '{"id":"not a number"}\n');
    cargo.pushRow({ id: 4 });
    await cargo.flushToFile(true);
    await cargo.rotateFile();
    await cargo.commitToClickhouseDB();
    assert.deepEqual(await ids(), ["4"]);
    assert.deepEqual(
      (await fs.readdir(folder)).sort(),
      [badJson, badType].map((f) => path.basename(f) + ".rejected"),
    );
    assert.equal(await fs.readFile(badJson + ".rejected", "utf8"), '{"id":1}\n{"id":');
  });

  it("isolates malformed UUIDs without blocking other files", async () => {
    await client.command({ query: `ALTER TABLE ${table} ADD COLUMN uuid UUID` });
    cargo.pushRow({ uuid: "invalid" });
    cargo.flushSync();
    cargo.pushRow({ id: 9 });
    cargo.flushSync();
    await cargo.commitToClickhouseDB();
    assert.deepEqual(await ids(), ["9"]);
    const files = await fs.readdir(folder);
    assert.equal(files.length, 1);
    assert(files[0].endsWith(".rejected"));
  });

  it("keeps pending data while the target table is absent, then replays it", async () => {
    cargo.pushRow({ id: 5 });
    cargo.flushSync();
    await cargo.rotateFile();
    const pending = await fs.readdir(folder);
    await client.command({ query: `DROP TABLE ${table}` });
    await assert.rejects(cargo.commitToClickhouseDB());
    assert.deepEqual(await fs.readdir(folder), pending);
    await createTable();
    await cargo.commitToClickhouseDB();
    assert.deepEqual(await ids(), ["5"]);
  });
});
