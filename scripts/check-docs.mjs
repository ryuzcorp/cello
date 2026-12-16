//Fails when any docs page has frontmatter that does not start on line 1,
//or has no frontmatter `title` and `description` (the style guide requires
//both on every page). A `<!-- Modified by Ryuz Corp ... -->` marker above
//the frontmatter makes Blume ignore the frontmatter.
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

const docs = new URL("../website/docs/", import.meta.url).pathname;

function* markdown(dir) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) yield* markdown(path);
    else if (/\.mdx?$/.test(entry.name)) yield path;
  }
}

//A `---`...`---` block on the given lines that sets both a `title:` and a
//`description:` key, searched in the first 20 lines so body horizontal
//rules never match.
function frontmatterBlock(lines) {
  const head = lines.slice(0, 20);
  const opens = head
    .map((line, i) => (line.trim() === "---" ? i : -1))
    .filter((i) => i >= 0);
  for (const open of opens) {
    const rest = head.slice(open + 1);
    const close = rest.findIndex((line) => line.trim() === "---");
    if (close === -1) return { open, complete: false };
    const body = rest.slice(0, close);
    const hasTitle = body.some((line) => /^title:\s*\S/.test(line));
    const hasDescription = body.some((line) => /^description:\s*\S/.test(line));
    if (hasTitle && hasDescription) return { open, complete: true };
    return { open, complete: false };
  }
  return null;
}

let failures = 0;
//The landing page stamps the release version in two places outside docs/:
//the hero eyebrow (`vX.Y.Z · ...`) and the JSON-LD `softwareVersion`. Both
//must track crates/cello/Cargo.toml, or the deployed site advertises a
//stale release (0.3.5 survived 0.3.6 unnoticed).
const crateToml = readFileSync(new URL("../crates/cello/Cargo.toml", import.meta.url), "utf8");
const crateVersion = crateToml.match(/^version\s*=\s*"([^"]+)"/m)?.[1];
let versionFailures = 0;
if (!crateVersion) {
  console.error("FAIL crates/cello/Cargo.toml: no version line");
  versionFailures++;
} else {
  const hero = readFileSync(new URL("../website/components/landing/Hero.astro", import.meta.url), "utf8");
  if (!hero.includes(`v${crateVersion} ·`)) {
    console.error(`FAIL website/components/landing/Hero.astro: eyebrow does not carry v${crateVersion}`);
    versionFailures++;
  }
  const landing = readFileSync(new URL("../website/pages/index.astro", import.meta.url), "utf8");
  if (!landing.includes(`softwareVersion: "${crateVersion}"`)) {
    console.error(`FAIL website/pages/index.astro: softwareVersion is not "${crateVersion}"`);
    versionFailures++;
  }
}
failures += versionFailures;
if (versionFailures === 0) {
  console.log(`landing version: hero eyebrow and softwareVersion track ${crateVersion}`);
}

for (const file of markdown(docs)) {
  const lines = readFileSync(file, "utf8").split("\n");
  const short = file.split("/docs/")[1];
  if (lines[0].trim() === "---") {
    const block = frontmatterBlock(lines);
    if (!block || block.open !== 0 || !block.complete) {
      console.error(`FAIL ${short}: frontmatter on line 1 needs title and description`);
      failures++;
    }
    continue;
  }
  const block = frontmatterBlock(lines);
  if (block?.complete || (block && block.open > 0)) {
    console.error(`FAIL ${short}: frontmatter does not start on line 1`);
    failures++;
    continue;
  }
  console.error(`FAIL ${short}: no frontmatter title and description`);
  failures++;
}
if (failures > 0) {
  console.error(`${failures} docs check failure(s)`);
  process.exit(1);
}
console.log("docs frontmatter: every page sets title and description on line 1");
