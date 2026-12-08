import { defineComponents } from "blume";

export default defineComponents({
  layout: {
    // The header's search trigger plus GitHub and Discord icon links.
    Search: "./components/HeaderSearch.astro",
  },
  mdx: {
    // Landing-only sections for the home page (docs/index.mdx).
    LandingHero: "./components/landing/Hero.astro",
    LandingRouting: "./components/landing/Routing.astro",
    LandingExamples: "./components/landing/Examples.astro",
    LandingDeploy: "./components/landing/Deploy.astro",
    LandingScale: "./components/landing/Scale.astro",
  },
});
