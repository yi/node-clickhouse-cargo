import assert from "node:assert/strict";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import debug from "debug";
import type { ClickHouseClient } from "@clickhouse/client";
import { Cargo } from "../cargo";
import { setTimeout as sleep } from "node:timers/promises";

const debuglog = debug("chcargo:test:09");

describe("reliability", function () {
  this.timeout(6000);
  let folder: string;
  const rows: unknown[] = [];
  const client = {
    async query() {
      return { json: async () => [{ version: "24.12" }] };
    },
    async insert({ values }: { values: AsyncIterable<unknown> }) {
      for await (const row of values) rows.push(row);
    },
  };

  /** Print every file in the cargo folder with its content, so the persisted
   * JSONL / legacy rows can be inspected in the test log. */
  async function dumpFolder(when: string) {
    const names = (await fs.readdir(folder)).sort();
    if (!names.length) {
      debuglog(`[${when}] folder is empty`);
      return;
    }
    for (const name of names) {
      const content = await fs.readFile(path.join(folder, name), "utf8");
      debuglog(`[${when}] ${name} >>>\n${content}`);
    }
  }

  beforeEach(async () => {
    folder = await fs.mkdtemp(path.join(os.tmpdir(), "cargo-reliability-"));
    rows.length = 0;
  });
  afterEach(() => fs.rm(folder, { recursive: true, force: true }));

  it("accounts for replacement, UTF8 and in-flight rows without dropping accepted data", async () => {
    const cargo = new Cargo(
      "users",
      { pathToCargoFolder: folder, dedupeKey: "id", maxBufferedRows: 1, maxBufferedBytes: 20 },
      client as unknown as ClickHouseClient,
    );
    cargo.pushRow({ id: "abc" });
    assert.throws(() => cargo.pushRow({ id: "abc", x: "汉字" }), RangeError);
    cargo.pushRow({ id: "abc", x: 2 });
    const pending = cargo.flushToFile(true);
    assert.throws(() => cargo.pushRow({ id: "b" }), RangeError);
    await pending;
    cargo.pushRow({ id: "b" });
    await cargo.flushToFile(true);
    await dumpFolder("buffered rows flushed within limits");
    await cargo.commitToClickhouseDB();
    assert.deepEqual(rows, [{ id: "abc", x: 2 }, { id: "b" }]);
  });

  it("recovers dead processes and leaves live writes alone", async () => {
    const cargo = new Cargo(
      "users",
      { pathToCargoFolder: folder },
      client as unknown as ClickHouseClient,
    );
    const base = path.join(folder, "cargo-v2_users.");
    const data = '{"id":1}\n';
    const live = base + "a_1.1.pending.jsonl.writing." + process.pid + ".9";
    await fs.writeFile(live, data);
    await fs.writeFile(base + "b_1.1.pending.jsonl.writing.2147483647.9", data);
    await fs.writeFile(base + "c_1.1.pending.jsonl.uploading.2147483647.abc", data);
    await fs.writeFile(base + "d_1.1.pending.jsonl.writing.2147483647.9", "{");
    await dumpFolder("abandoned writes before recovery");
    await cargo.commitToClickhouseDB();
    assert.equal(rows.length, 2);
    await dumpFolder("live temp kept, dead recovered, broken rejected");
    assert.equal(await fs.readFile(live, "utf8"), data);
    assert.equal((await fs.readdir(folder)).filter((n) => n.endsWith(".rejected")).length, 1);
  });

  it("reports disk errors and retains the batch", async () => {
    let notified = false;
    const cargo = new Cargo(
      "users",
      {
        pathToCargoFolder: folder,
        onFlushError: () => {
          notified = true;
        },
      },
      client as unknown as ClickHouseClient,
    );
    await fs.rmdir(folder);
    cargo.pushRow({ id: 2 });
    await assert.rejects(cargo.flushToFile(true));
    assert(notified);
    await fs.mkdir(folder);
    await cargo.flushToFile(true);
    await dumpFolder("batch retained after disk error, flushed again");
    await cargo.commitToClickhouseDB();
    assert.deepEqual(rows, [{ id: 2 }]);
  });

  it("continues flushing during a stalled insert and backs off after failure", async () => {
    let release!: () => void;
    let start!: () => void;
    const started = new Promise<void>((r) => {
      start = r;
    });
    const gate = new Promise<void>((r) => {
      release = r;
    });
    let attempts = 0,
      errors = 0;
    const slow = {
      ...client,
      async insert() {
        attempts++;
        start();
        await gate;
        throw Error("offline");
      },
    };
    const cargo = new Cargo(
      "users",
      {
        pathToCargoFolder: folder,
        commitInterval: 1000,
        onCommitError: () => {
          errors++;
        },
      },
      slow as unknown as ClickHouseClient,
    );
    cargo.pushRow({ id: 1 });
    await sleep(1050);
    await cargo.exam();
    await started;
    for (let i = 0; i < 100; i++) cargo.pushRow({ id: i });
    await cargo.exam();
    await dumpFolder("flushing continued while insert stalled");
    assert.equal((await fs.readdir(folder)).length, 2);
    release();
    for (let i = 0; i < 100 && !errors; i++) await sleep(10);
    assert.equal(errors, 1);
    await cargo.exam();
    await cargo.close();
    await dumpFolder("after backoff, batch retained for retry");
    assert.equal(attempts, 1);
    assert((await fs.readdir(folder)).every((n) => n.endsWith(".pending.jsonl")));
  });

  it("reports local memory and shared queue stats for this table only", async () => {
    const cargo = new Cargo(
      "users",
      { pathToCargoFolder: folder, dedupeKey: "id" },
      client as unknown as ClickHouseClient,
    );
    cargo.pushRow({ id: 1 });
    cargo.pushRow({ id: 1 });
    const memory = await cargo.getStats();
    assert.equal(memory.bufferedRows, 1);
    assert.equal(memory.deduplicatedRows, 1);
    assert.equal(memory.bufferedBytes, 9);
    cargo.flushSync();
    await fs.writeFile(path.join(folder, "cargo-v2_users.other.a_1.1.pending.jsonl"), "{}");
    const disk = await cargo.getStats();
    assert.equal(disk.pendingFiles, 1);
    assert.equal(disk.pendingBytes, 9);
    await dumpFolder("this table's file vs other table's file");
    await cargo.commitToClickhouseDB();
    assert((await cargo.getStats()).lastSuccessfulCommitAt);
  });

  it("invalidates cached validation after file repair", async () => {
    const offline = {
      ...client,
      async insert() {
        throw Error("offline");
      },
    };
    const cargo = new Cargo(
      "users",
      { pathToCargoFolder: folder },
      offline as unknown as ClickHouseClient,
    );
    cargo.pushRow({ id: 1 });
    cargo.flushSync();
    await assert.rejects(cargo.commitToClickhouseDB(), /offline/);
    const [name] = await fs.readdir(folder);
    await fs.writeFile(path.join(folder, name), "{");
    await dumpFolder("repaired file must be re-validated");
    await cargo.commitToClickhouseDB();
    assert.equal((await cargo.getStats()).rejectedFiles, 1);
  });

  it("checks configured UInt64 columns during enqueue and replay", async () => {
    const cargo = new Cargo(
      "users",
      { pathToCargoFolder: folder, columns: ["id"], legacyColumns: ["id"], uint64Columns: ["id"] },
      client as unknown as ClickHouseClient,
    );
    for (const invalid of [null, -1, "18446744073709551616", "", 1.1])
      assert.throws(() => cargo.push(invalid));
    assert.throws(() => cargo.pushRow({ nested: [NaN] }));
    cargo.push(18446744073709551615n);
    cargo.flushSync();
    await fs.writeFile(cargo.pathToCargoFile, "[null]");
    await cargo.rotateFile();
    await dumpFolder("valid named row vs legacy array with null id");
    await cargo.commitToClickhouseDB();
    assert.deepEqual(rows, [{ id: "18446744073709551615" }]);
    assert.equal((await cargo.getStats()).rejectedFiles, 1);
    await dumpFolder("legacy array with null id rejected, named row gone");
  });
});

it("shares the fallback on a failed version probe and retries later", async () => {
  const { detectBadEscapeSupport } = await import("../cargo");
  let calls = 0;
  const client = {
    async query() {
      if (++calls === 1) throw Error("offline");
      return { json: async () => [{ version: "24.12" }] };
    },
  } as unknown as ClickHouseClient;
  assert.deepEqual(
    await Promise.all([detectBadEscapeSupport(client), detectBadEscapeSupport(client)]),
    [false, false],
  );
  assert.equal(await detectBadEscapeSupport(client), true);
  assert.equal(calls, 2);
});
