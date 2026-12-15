const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { spawnSync } = require("node:child_process");

const root = path.resolve(__dirname, "..");
const testDir = path.join(root, "lib/test");
const selected = process.argv.slice(2);
const profile = process.env.CLICKHOUSE_CARGO_PROFILE;
// Suites wired to the shared client created by the auto-init from
// ~/.clickhouse-cargo/<profile>.json; 07-09 are fully offline.
const NEEDS_PROFILE = ["01", "02", "03", "04", "05", "06"];
const tests = fs
  .readdirSync(testDir)
  .filter((f) => /^\d+.*\.js$/.test(f))
  .sort();
if (selected.includes("05")) tests.push("../cluster-test/05-restore-bulks-when-cluster.js");
for (const name of tests) {
  const id = path.basename(name).slice(0, 2);
  if (selected.length && !selected.includes(id)) continue;
  if (!profile && NEEDS_PROFILE.includes(id)) {
    console.log("Skipping", name, "Set CLICKHOUSE_CARGO_PROFILE to run this suite.");
    if (selected.length) process.exitCode = 1;
    continue;
  }
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "cargo-suite-"));
  // auto-init resolves the cargo folder against cwd; pre-create the default one
  fs.mkdirSync(path.join(dir, "cargo_files"));
  try {
    const args = id === "05" ? [] : [require.resolve("mocha/bin/mocha.js")];
    const result = spawnSync(process.execPath, [...args, path.resolve(testDir, name)], {
      cwd: dir,
      stdio: "inherit",
    });
    if (result.status !== 0) process.exitCode = 1;
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}
