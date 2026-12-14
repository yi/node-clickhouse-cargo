const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { spawnSync } = require("node:child_process");

const root = path.resolve(__dirname, "..");
const testDir = path.join(root, "lib/test");
const selected = process.argv.slice(2);
const url = process.env.CARGO_TEST_URL;
const tests = fs
  .readdirSync(testDir)
  .filter((f) => /^\d+.*\.js$/.test(f))
  .sort();
if (selected.includes("05")) tests.push("../cluster-test/05-restore-bulks-when-cluster.js");
for (const name of tests) {
  const id = path.basename(name).slice(0, 2);
  if (selected.length && !selected.includes(id)) continue;
  if (!url && ["03", "04", "06"].includes(id)) {
    console.log("Skipping", name, "Set CARGO_TEST_URL to run integration tests.");
    if (selected.length) process.exitCode = 1;
    continue;
  }
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "cargo-suite-"));
  try {
    const args = id === "05" ? [] : [require.resolve("mocha/bin/mocha.js")];
    const result = spawnSync(process.execPath, [...args, path.resolve(testDir, name)], {
      cwd: dir,
      stdio: "inherit",
      env: { ...process.env, CLICKHOUSE_CARGO_PROFILE: "" },
    });
    if (result.status !== 0) process.exitCode = 1;
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}
