import { readFile } from "node:fs/promises";

// Exits 0 when node_modules matches package-lock.json. Otherwise it prints the
// first mismatches, or that the hidden lockfile is missing, and exits 1. It
// compares package-lock.json with node_modules/.package-lock.json, the hidden
// lockfile npm writes on install. It compares content, not file times: a
// checkout or rebase that rewrites package-lock.json with the same content must
// not force a reinstall. "Debugger UI Dependencies" in CONTRIBUTING.md lists
// the npm layouts it supports.
const read = async (path) => JSON.parse(await readFile(new URL(path, import.meta.url), "utf8")).packages;

const lock = await read("package-lock.json");
const installed = await read("node_modules/.package-lock.json").catch(() => null);
if (!installed) {
  console.error("ui/node_modules/.package-lock.json is missing or unreadable.");
  process.exit(1);
}

const problems = [];
for (const [path, entry] of Object.entries(lock)) {
  if (path === "") continue;
  const have = installed[path];
  if (!have) {
    // npm skips optional packages built for another platform.
    if (!entry.optional) problems.push(`${path}: not installed`);
    continue;
  }
  // A registry package is identified by its integrity, and npm can leave
  // `resolved` out of the hidden lockfile. A dependency with no integrity, such
  // as a git dependency or a file: directory, is identified by `resolved` (and
  // its version).
  const fields = have.integrity || entry.integrity ? ["version", "integrity"] : ["version", "resolved"];
  for (const field of fields) {
    if (have[field] !== entry[field]) {
      problems.push(`${path}: ${field} ${have[field] ?? "(none)"} installed, ${entry[field] ?? "(none)"} in the lock`);
    }
  }
}
for (const path of Object.keys(installed)) {
  if (!(path in lock)) problems.push(`${path}: installed but not in the lock`);
}

if (problems.length > 0) {
  const shown = problems.slice(0, 3).join("\n  ");
  const more = problems.length > 3 ? `\n  and ${problems.length - 3} more` : "";
  console.error(`ui/node_modules doesn't match ui/package-lock.json:\n  ${shown}${more}`);
  process.exit(1);
}
