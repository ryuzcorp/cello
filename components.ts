import { defineComponents } from "blume";

export default defineComponents({
  layout: {
    // The header's search trigger plus GitHub and Discord icon links.
    Search: "./components/HeaderSearch.astro",
  },
  mdx: {
    // Landing-only sections for the home page (docs/index.mdx).
    LandingShell: "./components/landing/LandingShell.astro",
    LandingHero: "./components/landing/Hero.astro",
    LandingProof: "./components/landing/Proof.astro",
    LandingUseCases: "./components/landing/UseCases.astro",
    LandingDeploy: "./components/landing/Deploy.astro",
    LandingPlatform: "./components/landing/Platform.astro",
    LandingCompare: "./components/landing/Compare.astro",
    LandingFaq: "./components/landing/Faq.astro",
    LandingClosing: "./components/landing/Closing.astro",
  },
});
