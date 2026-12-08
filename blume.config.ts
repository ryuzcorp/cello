import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { transformAsync } from "@babel/core";
import syntaxTypescript from "@babel/plugin-syntax-typescript";
import stylexBabelPlugin from "@stylexjs/babel-plugin";
import { defineConfig } from "blume";

const HERE = import.meta.dirname;
const LANDING_DIR = path.join(HERE, "components", "landing");
const VIRTUAL_STYLEX_ID = "virtual:cello-stylex.css";
const RESOLVED_VIRTUAL_STYLEX_ID = `\0${VIRTUAL_STYLEX_ID}`;

interface StylexMetadata {
  stylex?: unknown[];
}

function landingStylexFiles(): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(LANDING_DIR, { withFileTypes: true })) {
    if (!entry.isFile() || !/\.[jt]sx?$/u.test(entry.name)) {
      continue;
    }
    const full = path.join(LANDING_DIR, entry.name);
    if (readFileSync(full, "utf8").includes("@stylexjs/stylex")) {
      out.push(full);
    }
  }
  return out.sort();
}

async function transformStylexFile(
  code: string,
  filename: string,
): Promise<{ code: string; rules: unknown[] }> {
  const transformed = await transformAsync(code, {
    babelrc: false,
    configFile: false,
    filename,
    plugins: [
      [syntaxTypescript, { isTSX: filename.endsWith(".tsx") }],
      [
        stylexBabelPlugin,
        {
          dev: false,
          genConditionalClasses: true,
          runtimeInjection: false,
          treeshakeCompensation: true,
          unstable_moduleResolution: {
            rootDir: HERE,
            type: "commonJS",
          },
        },
      ],
    ],
  });

  const meta = transformed?.metadata as StylexMetadata | undefined;

  return {
    code: transformed?.code ?? code,
    rules: Array.isArray(meta?.stylex) ? meta.stylex : [],
  };
}

// Deterministic StyleX integration for the landing page (mirrors coatx/website
// and outer/web): compiles every landing StyleX module before emitting
// `virtual:cello-stylex.css` with `useLayers: true`. Because `base.css`
// declares `@layer coatx;` and imports `coatx/styles.css` inside `layer(coatx)`,
// Cello's top-level StyleX `priority*` layers sit above coatx cleanly.
function celloStylex() {
  return {
    name: "cello-landing-stylex",
    hooks: {
      "astro:config:setup"({ updateConfig }: { updateConfig: (cfg: unknown) => void }) {
        const rulesByFile = new Map<string, unknown[]>();

        updateConfig({
          vite: {
            plugins: [
              {
                name: "cello-landing-stylex-vite",
                enforce: "pre",
                resolveId(id: string) {
                  if (id === VIRTUAL_STYLEX_ID) {
                    return RESOLVED_VIRTUAL_STYLEX_ID;
                  }
                  return undefined;
                },
                async load(id: string) {
                  if (id !== RESOLVED_VIRTUAL_STYLEX_ID) {
                    return undefined;
                  }
                  const files = landingStylexFiles();
                  for (const file of files) {
                    if (!rulesByFile.has(file)) {
                      const source = readFileSync(file, "utf8");
                      const { rules } = await transformStylexFile(source, file);
                      rulesByFile.set(file, rules);
                    }
                  }
                  const allRules = files.flatMap((file) => rulesByFile.get(file) ?? []);
                  return allRules.length > 0
                    ? stylexBabelPlugin.processStylexRules(allRules, {
                        useLayers: true,
                      })
                    : "/* cello stylex */";
                },
                async transform(code: string, id: string) {
                  const cleanId = id.split("?")[0] ?? id;
                  if (
                    !cleanId.includes("/components/landing/") ||
                    !/\.[jt]sx?$/u.test(cleanId) ||
                    !code.includes("@stylexjs/stylex")
                  ) {
                    return undefined;
                  }
                  const { code: nextCode, rules } = await transformStylexFile(code, cleanId);
                  rulesByFile.set(cleanId, rules);
                  return { code: nextCode, map: null };
                },
              },
            ],
          },
        });
      },
    },
  };
}

export default defineConfig({
  title: "Cello",
  description:
    "Self-hosted Cloudflare Durable Objects and Workers on Linux. Single-writer SQLite cells backed by S3, R2, GCS, or Azure — Apache-2.0.",
  logo: {
    image: "/cello-icon.svg",
    text: "Cello",
  },
  github: {
    owner: "ryuzcorp",
    repo: "cello",
  },
  integrations: [celloStylex()],
  navigation: {
    actions: [{ href: "/quickstart", label: "Quickstart" }],
    sidebar: [
      {
        label: "Get started",
        items: ["/introduction", "/install", "/quickstart"],
      },
      {
        label: "Build & deploy",
        items: [
          "/guides/local-dev",
          "/guides/storage",
          "/guides/deploy",
          "/guides/staged-versions",
        ],
      },
      {
        label: "Operate in production",
        items: [
          "/guides/run-fleet",
          "/guides/security",
          "/guides/telemetry",
          "/guides/upgrade",
        ],
      },
      {
        label: "Core concepts",
        items: [
          "/concepts/durability",
          "/concepts/security-boundary",
          "/concepts/testing",
        ],
      },
      {
        label: "Services",
        root: "/services",
        items: [
          "/services",
          {
            label: "Compute",
            items: [
              "/services/workers",
              "/services/dynamic-workers",
              "/services/containers",
            ],
          },
          {
            label: "State & storage",
            items: [
              "/services/durable-objects",
              "/services/durable-object-facets",
              "/services/d1",
              "/services/kv",
              "/services/r2",
              "/services/cache",
            ],
          },
          {
            label: "Async & scheduling",
            items: [
              "/services/queues",
              "/services/workflows",
              "/services/cron-triggers",
            ],
          },
          {
            label: "Delivery",
            items: ["/services/static-assets"],
          },
        ],
      },
      {
        label: "Reference",
        root: "/reference",
        items: [
          "/reference",
          "/reference/cli",
          "/reference/configuration",
          "/reference/cloudflare-compat",
          "/reference/limits",
          "/reference/wasm",
        ],
      },
      {
        label: "Project",
        items: [
          {
            label: "What Cello adds",
            items: [
              "/project/what-cello-adds",
              "/project/what-cello-adds/fleet-durability",
              "/project/what-cello-adds/workers-compat",
              "/project/what-cello-adds/runtime",
              "/project/what-cello-adds/storage",
              "/project/what-cello-adds/security-hardening",
              "/project/what-cello-adds/efficiency",
              "/project/what-cello-adds/cli",
              "/project/what-cello-adds/telemetry",
            ],
          },
          "/project/contributing",
          "/project/release-smoke",
          "/project/style-guide",
        ],
      },
    ],
    tabs: [
      { href: "/introduction", label: "Docs", path: "/" },
      { href: "/services", label: "Services", path: "/services" },
      { href: "/reference", label: "Reference", path: "/reference" },
      { href: "/changelog", label: "Changelog", path: "/changelog" },
    ],
  },
  footer: {
    copyright: "© 2026 Ryuz Corp.",
    links: [
      { label: "Install", href: "/install" },
      { label: "Quickstart", href: "/quickstart" },
      { label: "Durability", href: "/concepts/durability" },
      { label: "Compatibility", href: "/reference/cloudflare-compat" },
      { label: "Changelog", href: "/changelog" },
      { label: "Ryuz Corp", href: "https://ryuzcorp.com/" },
    ],
    socials: {
      discord: "https://discord.gg/WnVTMCTz74",
      x: "https://x.com/ryuzcorp",
    },
  },
  theme: {
    // Brand hue (cello orange) via the curated preset, so links and accents
    // keep WCAG AA contrast in both modes. The raw brand mark #F8491D is
    // reserved for the OG card palette and display accents, not body text.
    accent: "orange",
    fonts: {
      display: "geist",
      body: "geist",
      mono: "geist-mono",
    },
  },
  agents: {
    llmsTxt: {
      details:
        "Cello is an Apache-2.0 self-hosted runtime for Cloudflare Workers and Durable Objects (continuation of denoland/celld with 136 patches). Each Durable Object is a single-writer cell with its own SQLite database; long-term state, deployments, and ownership records live in an S3-compatible, Google Cloud Storage, or Azure Blob Storage bucket with no separate control plane or consensus cluster. Start with /install, /quickstart, /guides/run-fleet, /concepts/durability, and /reference/cloudflare-compat.",
    },
  },
  seo: {
    og: {
      // SVG: the card inlines the mark; a PNG would fall back to an
      // accent-initial tile. Palette accent is the raw brand orange.
      logo: "/cello-icon.svg",
      palette: { accent: "#F8491D" },
    },
    organization: {
      logo: "/cello-logo.png",
      sameAs: [
        "https://github.com/ryuzcorp/cello",
        "https://discord.gg/WnVTMCTz74",
        "https://x.com/ryuzcorp",
      ],
    },
    sitemap: true,
    robots: true,
    structuredData: true,
  },
  deployment: {
    site: "https://cello.ryuzcorp.com",
  },
  redirects: [
    { from: "/operations", to: "/guides/run-fleet", status: 301 },
    { from: "/compatibility", to: "/guides/upgrade", status: 301 },
    { from: "/staged-invoke", to: "/guides/staged-versions", status: 301 },
    { from: "/telemetry", to: "/guides/telemetry", status: 301 },
    { from: "/security", to: "/guides/security", status: 301 },
    { from: "/guarantees", to: "/concepts/durability", status: 301 },
    { from: "/testing", to: "/concepts/testing", status: 301 },
    { from: "/cloudflare-compat", to: "/reference/cloudflare-compat", status: 301 },
    { from: "/limitations", to: "/reference/limits", status: 301 },
    { from: "/wasm", to: "/reference/wasm", status: 301 },
    { from: "/contributing", to: "/project/contributing", status: 301 },
    { from: "/what-cello-adds", to: "/project/what-cello-adds", status: 301 },
    { from: "/what-cello-adds/:slug*", to: "/project/what-cello-adds/:slug*", status: 301 },
  ],
});
