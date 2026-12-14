import { init, close } from "../";
import { randomUUID } from "node:crypto";
import os from "node:os";
import { createCargo } from "../";
import debug from "debug";
import assert from "assert";
import fs from "fs";
import path from "path";
import _ from "lodash";
import { sleep } from "../utils";
import type { Cargo } from "../cargo";

const debuglog = debug("chcargo:test:02");

const folder = fs.mkdtempSync(path.join(os.tmpdir(), "cargo-unit-"));
init({
  url: process.env.CARGO_TEST_URL || "http://127.0.0.1:1",
  pathToCargoFolder: folder,
  commitInterval: 60000,
});
const TABLE_NAME = "default.cargo_" + randomUUID().replace(/-/g, ""); // Changed from cargo_test.unittest02 to use default database
const NUM_OF_LINE = 429; // NOTE: bulk flushs every 100 lines

describe("push log to cargo and flush manully", function () {
  this.timeout(20000);

  const theCargo: Cargo = createCargo(TABLE_NAME);

  const columnValueString = Date.now().toString(36);

  it("push to cargo and flush manully", async () => {
    for (let i = 0; i < NUM_OF_LINE; i++) {
      theCargo.push(new Date(), i, columnValueString);
    }
    await theCargo.flushToFile();
  });

  it("cargo should flush to file", () => {
    assert(fs.existsSync(pending(theCargo)), `log file not exist on ${pending(theCargo)}`);
  });

  it("exam content written on hd file", (done) => {
    const contentInHD = fs.readFileSync(pending(theCargo), "utf8");
    const contentInHDArr = _.compact(contentInHD.split(/\r|\n|\r\n/));

    assert(
      contentInHDArr.length === NUM_OF_LINE,
      `unmatching output length. NUM_OF_LINE:${NUM_OF_LINE}, contentInHDArr.length:${contentInHDArr.length}`,
    );

    for (let i = 0; i < contentInHDArr.length; i++) {
      const line = JSON.parse(contentInHDArr[i]);
      assert(line[1] === i, "unmatching field 1");
      assert(line[2] === columnValueString, "unmatching field 2");
    }

    done();
  });
});

describe("push log to cargo and flush automatically", function () {
  this.timeout(20000);

  const theCargo: Cargo = createCargo(`${TABLE_NAME}_set2`);

  const columnValueString = Date.now().toString(36);

  it("push to cargo and flush manully", async () => {
    for (let i = 0; i < NUM_OF_LINE; i++) {
      theCargo.push(new Date(), i, columnValueString);
    }
    await sleep(2);
  });

  it("cargo should flush to file", () => {
    assert(fs.existsSync(pending(theCargo)), `log file not exist on ${pending(theCargo)}`);
  });

  it("exam content written on hd file", (done) => {
    const contentInHD = fs.readFileSync(pending(theCargo), "utf8");
    const contentInHDArr = _.compact(contentInHD.split(/\r|\n|\r\n/));
    debuglog("[exam hd content] contentInHDArr:", contentInHDArr);

    assert(
      contentInHDArr.length === NUM_OF_LINE,
      `unmatching output length. NUM_OF_LINE:${NUM_OF_LINE}, contentInHDArr.length:${contentInHDArr.length}`,
    );

    for (let i = 0; i < contentInHDArr.length; i++) {
      const line = JSON.parse(contentInHDArr[i]);
      assert(line[1] === i, "unmatching field 1");
      assert(line[2] === columnValueString, "unmatching field 2");
    }

    done();
  });
});

function pending(c: Cargo) {
  const name = fs
    .readdirSync(folder)
    .find((f) => f.startsWith("cargo_" + c.tableName + ".") && f.endsWith(".uncommitted"));
  assert(name);
  return path.join(folder, name);
}

after(async () => {
  await close();
  fs.rmSync(folder, { recursive: true, force: true });
});
