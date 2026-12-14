import assert from "node:assert/strict";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { createClient } from "@clickhouse/client";
import { Cargo } from "../cargo";

describe("dedupeKey before JSONL persistence", () => {
  const client = createClient();
  let folder: string;
  let cargo: Cargo;

  async function readPending(suffix: string) {
    const names = (await fs.readdir(folder)).filter((n) => n.endsWith(suffix)).sort();
    return (await Promise.all(names.map((n) => fs.readFile(path.join(folder, n), "utf8")))).join(
      "",
    );
  }

  beforeEach(async () => {
    folder = await fs.mkdtemp(path.join(os.tmpdir(), "cargo-dedupe-"));
    cargo = new Cargo(
      "db.users",
      {
        pathToCargoFolder: folder,
        columns: ["id", "name"],
        dedupeKey: "id",
        maxTime: 60000,
      },
      client,
    );
  });
  afterEach(() => fs.rm(folder, { recursive: true, force: true }));
  after(() => client.close());

  async function rows() {
    const text = await readPending(".pending.jsonl");
    return text
      .trimEnd()
      .split("\n")
      .map((line) => JSON.parse(line));
  }

  it("retains the last complete row, treats zero as a key and preserves unkeyed records", async () => {
    cargo.pushRow({ id: 0, obsolete: true });
    cargo.pushRow({ name: "missing" });
    cargo.pushRow({ id: null, name: "one" });
    cargo.pushRow({ id: null, name: "two" });
    cargo.push("0", "string key");
    cargo.push(0, "last");
    cargo.flushSync();
    assert.deepEqual(await rows(), [
      { name: "missing" },
      { id: null, name: "one" },
      { id: null, name: "two" },
      { id: "0", name: "string key" },
      { id: 0, name: "last" },
    ]);
  });

  it("uses incoming row count for flush timing and starts a new window after each flush", async () => {
    for (let i = 0; i <= cargo.maxRows; i++) cargo.push(1, String(i));
    await cargo.flushToFile();
    cargo.push(1, "next window");
    cargo.flushSync();
    assert.deepEqual(await rows(), [
      { id: 1, name: String(cargo.maxRows) },
      { id: 1, name: "next window" },
    ]);
  });

  it("merges a failed async append with newer input and retains the original count for retry", async () => {
    await fs.rmdir(folder);
    for (let i = 0; i <= cargo.maxRows; i++) cargo.push(1, String(i));
    cargo.push(2, "carry over");
    const failed = cargo.flushToFile();
    cargo.push(1, "newer during write");
    await assert.rejects(failed);
    await fs.mkdir(folder);
    await cargo.flushToFile();
    assert.deepEqual(await rows(), [
      { id: 2, name: "carry over" },
      { id: 1, name: "newer during write" },
    ]);
  });

  it("rejects values that would silently serialize as null or lose precision", () => {
    for (const value of [NaN, Infinity, -Infinity, new Date(NaN), Number.MAX_SAFE_INTEGER + 1]) {
      assert.throws(() => cargo.pushRow({ id: value }));
    }
  });

  it("waits for the active write and persists subsequent rows on shutdown", async () => {
    cargo.pushRow({ id: 1 });
    const first = cargo.flushToFile(true);
    cargo.pushRow({ id: 2 });
    const closing = cargo.close();
    assert.throws(() => cargo.pushRow({ id: 3 }));
    await Promise.all([first, closing]);
    assert.deepEqual(await rows(), [{ id: 1 }, { id: 2 }]);
  });

  it("preserves duplicates by default and leaves legacy positional rows alone", async () => {
    cargo = new Cargo("db.users", { pathToCargoFolder: folder }, client);
    cargo.pushRow({ id: 1 });
    cargo.pushRow({ id: 1 });
    cargo.flushSync();
    assert.deepEqual(await rows(), [{ id: 1 }, { id: 1 }]);
    cargo = new Cargo("db.users", { pathToCargoFolder: folder, dedupeKey: "id" }, client);
    cargo.push(1);
    cargo.push(1);
    await cargo.flushToFile(true);
    assert.equal(await readPending(".uncommitted"), "[1]\n[1]\n");
  });
});
