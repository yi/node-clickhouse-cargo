import { init, close } from "../";
import { randomUUID } from "node:crypto";
import os from "node:os";
import { createCargo, getClickhouseClient } from "../";
import debug from "debug";
import assert from "assert";
import fs from "fs";
import path from "path";
import type { Cargo } from "../cargo";

const debuglog = debug("chcargo:test:03");

const folder = fs.mkdtempSync(path.join(os.tmpdir(), "cargo-unit-"));
init({
  url: process.env.CARGO_TEST_URL || "http://127.0.0.1:1",
  pathToCargoFolder: folder,
  commitInterval: 60000,
});
const TABLE_NAME = "default.cargo_" + randomUUID().replace(/-/g, "");

let STATEMENT_CREATE_TABLE = `CREATE TABLE IF NOT EXISTS ${TABLE_NAME}
(
  \`time\` DateTime ,
  \`step\`  UInt32,
  \`pos_id\` String DEFAULT ''
)
ENGINE = Memory()`;

STATEMENT_CREATE_TABLE = STATEMENT_CREATE_TABLE.replace(/\n|\r/g, " ");

const STATEMENT_DROP_TABLE = `DROP TABLE IF EXISTS ${TABLE_NAME}`;

const columnValueString = Date.now().toString(36);

const STATEMENT_SELECT = `SELECT * FROM ${TABLE_NAME} WHERE pos_id='${columnValueString}' ORDER BY step;`;

const NUM_OF_LINE = 27891; // NOTE: bulk flushs every 100 lines

(process.env.CARGO_TEST_URL ? describe : describe.skip)("commit bulk", function () {
  let theCargo: Cargo | null = null;

  this.timeout(30000);

  before(async function () {
    assert(process.env.CARGO_TEST_URL);
    // clean up clickhouse table
    const client = getClickhouseClient()!;
    await client.exec({
      query: STATEMENT_DROP_TABLE,
    });
    await client.exec({
      query: STATEMENT_CREATE_TABLE,
    });
    theCargo = createCargo(TABLE_NAME);
  });

  it("push to cargo", async function () {
    for (let i = 0; i < NUM_OF_LINE; i++) {
      theCargo!.push(new Date(), i, columnValueString);
    }
    await theCargo!.flushToFile(true);
    await theCargo!.commitToClickhouseDB(); // wait file stream flush
  });

  it("bulk should committed", function (done) {
    assert(!fs.existsSync(theCargo!.pathToCargoFile), "local file must be cleared");
    done();
  });

  it("records should be written into remote ClickHouse server", async function () {
    const client = getClickhouseClient()!;
    const resultSet = await client.query({
      query: STATEMENT_SELECT,
      format: "JSON",
    });
    const result = await resultSet.json<{ step: number }>();
    const { data } = result;

    debuglog(`[read db] data length:${data.length}`);
    assert(
      data.length === NUM_OF_LINE,
      `unmatching row length local:${NUM_OF_LINE}, remote:${data.length}`,
    );

    for (let i = 0; i < NUM_OF_LINE; i++) {
      assert(data[i].step === i, `unmatching field ${JSON.stringify(data[i])} `);
    }
  });
});

after(async () => {
  await getClickhouseClient()!.command({ query: STATEMENT_DROP_TABLE });
});

after(async () => {
  await close();
  fs.rmSync(folder, { recursive: true, force: true });
});
