import { close } from "../";
import { randomUUID } from "node:crypto";
import { createCargo, getClickhouseClient } from "../";
import debug from "debug";
import assert from "assert";
import fs from "fs";
import path from "path";
import type { Cargo } from "../cargo";

const debuglog = debug("chcargo:test:04");

// Relies on the auto-init from CLICKHOUSE_CARGO_PROFILE.
let folder: string;
const TABLE_NAME = "default.cargo_" + randomUUID().replace(/-/g, "");

let STATEMENT_CREATE_TABLE = `CREATE TABLE IF NOT EXISTS ${TABLE_NAME}
(
  \`time\` DateTime ,
  \`step\`  UInt32,
  \`pos_id\` String DEFAULT ''
)
ENGINE = Memory()`;

STATEMENT_CREATE_TABLE = STATEMENT_CREATE_TABLE.replace(/\n|\r/g, " ");

const columnValueString = Date.now().toString(36);

const STATEMENT_DROP_TABLE = `DROP TABLE IF EXISTS ${TABLE_NAME}`;

const STATEMENT_SELECT = `SELECT * FROM ${TABLE_NAME} WHERE pos_id='${columnValueString}' ORDER BY step;`;

const NUM_OF_LINE = 339;
const NUM_OF_FILES = 111;
const TOTAL_ROWS = NUM_OF_LINE * NUM_OF_FILES;

(process.env.CLICKHOUSE_CARGO_PROFILE ? describe : describe.skip)(
  "restore-local-rotations",
  function () {
    this.timeout(200000);

    let theCargo: Cargo | null = null;

    before(async function () {
      assert(process.env.CLICKHOUSE_CARGO_PROFILE);
      // clean up clickhouse table
      const client = getClickhouseClient()!;
      await client.exec({
        query: STATEMENT_DROP_TABLE,
      });
      await client.exec({
        query: STATEMENT_CREATE_TABLE,
      });
      theCargo = createCargo(TABLE_NAME);
      folder = theCargo.pathToCargoFolder;
    });

    it("prepare local rotations", async function () {
      for (let j = 0; j < NUM_OF_FILES; j++) {
        try {
          const theFilepath = path.join(
            folder,
            `cargo_${TABLE_NAME}.${(Date.now() + j).toString(36)}_unittest.nocluster.uncommitted`,
          );
          debuglog(`[prepare ${j}] theFilepath:`, theFilepath);

          let content = "";
          for (let i = 0; i < NUM_OF_LINE; i++) {
            const arr = [
              Math.round((Date.now() + j) / 1000),
              j * NUM_OF_LINE + i,
              columnValueString,
            ];
            content += JSON.stringify(arr) + "\n";
          }
          content = content.substr(0, content.length - 1);
          fs.writeFileSync(theFilepath, content);
        } catch (err) {
          console.log("failed error:", err);
        }
      }
      await theCargo!.commitToClickhouseDB();
      await theCargo!.commitToClickhouseDB();
    });

    it("local bulks should be commit to ClickHouse", async function () {
      const client = getClickhouseClient()!;
      const resultSet = await client.query({
        query: STATEMENT_SELECT,
        format: "JSON",
      });
      const result = await resultSet.json<{ step: number }>();
      const { data } = result;

      debuglog(`[read db] data length:${data.length}`);
      assert(
        data.length === TOTAL_ROWS,
        `unmatching row length local:${TOTAL_ROWS}, remote:${data.length}`,
      );

      for (let i = 0; i < TOTAL_ROWS; i++) {
        assert(data[i].step === i, `unmatching field ${JSON.stringify(data[i])} `);
      }
    });
  },
);

after(async () => {
  await getClickhouseClient()!.command({ query: STATEMENT_DROP_TABLE });
});

after(async () => {
  await close();
});
