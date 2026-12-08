import { defineConfig } from "blume";

export default defineConfig({
  title: "Cello",
  description:
    "Self-hosted, distributed Durable Objects. Run a Cloudflare Workers application on your own machines.",
  logo: {
    image: "/cello-icon.svg",
  },
  github: {
    owner: "ryuzcorp",
    repo: "cello",
  },
  footer: {
    copyright: "© 2026 Ryuz Corp.",
    links: [
      { label: "GitHub", href: "https://github.com/ryuzcorp/cello" },
      { label: "Changelog", href: "/changelog" },
    ],
  },
  theme: {
    // Brand hue (cello orange) via the curated preset, so links and accents
    // keep WCAG AA contrast in both modes. The raw brand mark #F8491D is
    // reserved for the OG card palette, not body text.
    accent: "orange",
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
      sameAs: ["https://github.com/ryuzcorp/cello"],
    },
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
