import { close } from "../";
import { createCargo, isInited } from "../";
import assert from "assert";
import { supportsBadEscapeSetting } from "../cargo";
import type { Cargo } from "../cargo";

// Relies on the auto-init from CLICKHOUSE_CARGO_PROFILE; the cargo folder is
// the one resolved by init() against this process's cwd.
const QUERY = "test.cargo0";
const QUERY1 = "test.cargo1";

describe("init clickhouse_cargo", () => {
  let cargo0: Cargo | null = null;

  it("auto init when env set", (done) => {
    assert(isInited(), "should auto init when env set");
    done();
  });

  it("cargo must be created with tableName", (done) => {
    assert.throws(() => {
      createCargo();
    }, /tableName/);

    assert.throws(() => {
      createCargo("select * from dual");
    }, /tableName/);

    cargo0 = createCargo(QUERY);
    //console.log(cargo0);
    assert(cargo0);
    assert(cargo0.tableName === QUERY, "bad cargo0.tableName");
    done();
  });

  it("create multiple cargoes with the same statement should result in one shared cargo", (done) => {
    const cargo1 = createCargo(QUERY);
    const cargo2 = createCargo(QUERY);
    const cargo3 = createCargo(QUERY);
    assert(cargo0 === cargo1 && cargo1 === cargo2 && cargo2 === cargo3);
    const cargo4 = createCargo(QUERY1);
    assert(cargo4 !== cargo3);
    done();
  });
});

describe("supportsBadEscapeSetting", () => {
  // the setting was introduced in ClickHouse v24.4
  it("v24.4 is the first supported version", () => {
    assert.strictEqual(supportsBadEscapeSetting("24.4"), true);
    assert.strictEqual(supportsBadEscapeSetting("24.4.1"), true);
    assert.strictEqual(supportsBadEscapeSetting("24.4.2.2283"), true);
  });

  it("versions below v24.4 are unsupported", () => {
    assert.strictEqual(supportsBadEscapeSetting("24.3"), false);
    assert.strictEqual(supportsBadEscapeSetting("24.3.9.2913"), false);
    assert.strictEqual(supportsBadEscapeSetting("23.8"), false);
    assert.strictEqual(supportsBadEscapeSetting("1.1.54384"), false);
  });

  it("versions above v24 are supported", () => {
    assert.strictEqual(supportsBadEscapeSetting("25.1"), true);
    assert.strictEqual(supportsBadEscapeSetting("25.12.3.71"), true);
  });

  it("unparsable versions count as unsupported", () => {
    assert.strictEqual(supportsBadEscapeSetting(""), false);
    assert.strictEqual(supportsBadEscapeSetting("unknown"), false);
    assert.strictEqual(supportsBadEscapeSetting("24"), false); // no minor part
  });
});

after(async () => {
  await close();
});
