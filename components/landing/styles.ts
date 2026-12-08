import * as stylex from "@stylexjs/stylex";
import { colors, fonts, motion, radii, shadows } from "coatx/tokens.stylex";
import { clTokens } from "./tokens.stylex";

const LG = "@media (min-width: 64rem)";
const MD = "@media (min-width: 48rem)";
const SM = "@media (min-width: 40rem)";
const REDUCED_MOTION = "@media (prefers-reduced-motion: reduce)";
const FINE_HOVER = "@media (hover: hover) and (pointer: fine)";

const pulseKeyframes = stylex.keyframes({
  "0%, 100%": { opacity: 1 },
  "50%": { opacity: 0.4 },
});

export const s = stylex.create({
  root: {
    backgroundColor: clTokens.paper,
    color: clTokens.ink,
    fontFamily: fonts.sans,
    fontSize: "1rem",
    lineHeight: 1.55,
    overflowX: "clip",
    width: "100%",
  },

  section: {
    backgroundColor: clTokens.paper,
    borderTopColor: clTokens.line,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    color: clTokens.ink,
    paddingBlock: {
      default: "4.25rem",
      [LG]: "6rem",
    },
  },

  sectionSurface: {
    backgroundColor: clTokens.surface,
    borderTopColor: clTokens.line,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    color: clTokens.ink,
    paddingBlock: {
      default: "4.25rem",
      [LG]: "6rem",
    },
  },

  sectionHero: {
    backgroundColor: clTokens.paper,
    color: clTokens.ink,
    paddingBlock: {
      default: "3rem",
      [LG]: "5rem",
    },
  },

  wrap: {
    marginInline: "auto",
    maxWidth: "75rem",
    paddingInline: {
      default: "1.25rem",
      [MD]: "2rem",
    },
    width: "100%",
  },

  /* Typography */
  kicker: {
    color: clTokens.brandDeep,
    fontSize: "0.75rem",
    fontWeight: 700,
    letterSpacing: "0.12em",
    marginBottom: "0.75rem",
    marginTop: 0,
    textTransform: "uppercase",
  },

  h1: {
    color: clTokens.ink,
    fontSize: "clamp(2.5rem, 5.2vw, 4.125rem)",
    fontWeight: 650,
    letterSpacing: "-0.035em",
    lineHeight: 1.04,
    marginBottom: 0,
    marginTop: 0,
    textWrap: "balance",
  },

  h1Line: {
    display: "block",
  },

  h1Accent: {
    color: clTokens.brand,
    display: "block",
  },

  h2: {
    color: clTokens.ink,
    fontSize: "clamp(1.875rem, 3.6vw, 2.875rem)",
    fontWeight: 650,
    letterSpacing: "-0.03em",
    lineHeight: 1.08,
    marginBottom: 0,
    marginTop: 0,
    maxWidth: "22ch",
    textWrap: "balance",
  },

  h3: {
    color: clTokens.ink,
    fontSize: "1.25rem",
    fontWeight: 600,
    letterSpacing: "-0.02em",
    lineHeight: 1.25,
    marginBottom: "0.5rem",
    marginTop: 0,
  },

  heroLede: {
    color: clTokens.muted,
    fontSize: {
      default: "1.0625rem",
      [MD]: "1.25rem",
    },
    lineHeight: 1.5,
    marginBottom: 0,
    marginTop: "1.5rem",
    maxWidth: "46ch",
    textWrap: "pretty",
  },

  lede: {
    color: clTokens.muted,
    fontSize: {
      default: "1.0625rem",
      [MD]: "1.1875rem",
    },
    lineHeight: 1.5,
    marginBottom: 0,
    marginTop: "1rem",
    maxWidth: "48ch",
    textWrap: "pretty",
  },

  link: {
    color: clTokens.brandDeep,
    fontWeight: 600,
    textDecoration: "underline",
    textDecorationThickness: "1px",
    textUnderlineOffset: "3px",
    transitionDuration: "150ms",
    transitionProperty: "color",
  },

  inlineCode: {
    backgroundColor: clTokens.surfaceSubtle,
    borderRadius: radii.xs,
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.875em",
    paddingBlock: "0.1em",
    paddingInline: "0.35em",
  },

  /* Hero Layout */
  heroGrid: {
    alignItems: "center",
    display: "grid",
    gap: {
      default: "2.5rem",
      [LG]: "3.5rem",
    },
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "minmax(0, 1.12fr) minmax(0, 0.88fr)",
    },
  },

  eyebrowRow: {
    alignItems: "center",
    display: "flex",
    flexWrap: "wrap",
    gap: "0.5rem",
    marginBottom: "1.25rem",
  },

  eyebrowBadge: {
    backgroundColor: clTokens.brandTint,
    borderColor: clTokens.compareHighlightBorder,
    color: clTokens.brandDeep,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 600,
    paddingBlock: "0.25rem",
    paddingInline: "0.625rem",
  },

  eyebrowMeta: {
    color: clTokens.soft,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
  },

  heroActions: {
    alignItems: "center",
    display: "flex",
    flexWrap: "wrap",
    gap: "0.75rem",
    marginTop: "2rem",
  },

  ctaPrimary: {
    backgroundColor: clTokens.brand,
    borderColor: clTokens.brand,
    color: "#ffffff",
    fontWeight: 600,
    height: "3rem",
    paddingInline: "1.375rem",
  },

  ctaGhost: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.line,
    color: clTokens.ink,
    fontWeight: 600,
    height: "3rem",
    paddingInline: "1.25rem",
  },

  /* Copyable Install Bar (Outer CopyMcp inspired) */
  installBox: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.line,
    borderRadius: radii.lg,
    borderStyle: "solid",
    borderWidth: 1,
    boxShadow: shadows.xs,
    marginTop: "1.5rem",
    maxWidth: "36rem",
    overflow: "hidden",
  },

  installTop: {
    alignItems: "center",
    borderBottomColor: clTokens.line,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
    display: "flex",
    justifyContent: "space-between",
    paddingBlock: "0.375rem",
    paddingInline: "0.5rem",
  },

  installTabs: {
    backgroundColor: "transparent",
    gap: "0.25rem",
    paddingBlock: 0,
    paddingInline: 0,
  },

  installTab: {
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    height: "1.625rem",
    paddingInline: "0.625rem",
  },

  installLabel: {
    color: clTokens.soft,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    paddingRight: "0.375rem",
  },

  installRow: {
    alignItems: "stretch",
    display: "flex",
    minHeight: "3rem",
  },

  installCmd: {
    alignItems: "center",
    color: clTokens.ink,
    display: "flex",
    flexGrow: 1,
    fontFamily: fonts.mono,
    fontSize: "0.8125rem",
    marginBlock: 0,
    overflowX: "auto",
    paddingBlock: "0.625rem",
    paddingInline: "0.875rem",
    whiteSpace: "nowrap",
  },

  installPrompt: {
    color: clTokens.brand,
    marginRight: "0.5rem",
    userSelect: "none",
  },

  installCopyBtn: {
    borderBottomWidth: 0,
    borderLeftColor: clTokens.line,
    borderLeftStyle: "solid",
    borderLeftWidth: 1,
    borderRadius: 0,
    borderRightWidth: 0,
    borderTopWidth: 0,
    flexShrink: 0,
    fontFamily: fonts.sans,
    fontSize: "0.8125rem",
    fontWeight: 600,
    height: "auto",
    minWidth: "5.25rem",
    paddingInline: "0.875rem",
  },

  heroNote: {
    color: clTokens.soft,
    fontSize: "0.8125rem",
    lineHeight: 1.5,
    marginBottom: 0,
    marginTop: "0.875rem",
  },

  /* Hero Interactive Fleet Failover Simulator Panel (Outer DeployTimeline inspired) */
  simWrap: {
    justifySelf: {
      default: "stretch",
      [LG]: "end",
    },
    maxWidth: "33rem",
    width: "100%",
  },

  simPanel: {
    backgroundColor: clTokens.termBg,
    borderColor: clTokens.termBorder,
    borderRadius: "1.125rem",
    borderStyle: "solid",
    borderWidth: 1,
    boxShadow: "0 36px 72px -36px rgba(18, 14, 12, 0.55)",
    color: clTokens.termInk,
    fontSize: "0.8125rem",
    overflow: "hidden",
  },

  simBar: {
    alignItems: "center",
    borderBottomColor: clTokens.termBorder,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
    color: clTokens.termMuted,
    display: "flex",
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    justifyContent: "space-between",
    paddingBlock: "0.75rem",
    paddingInline: "1.125rem",
  },

  simStatus: {
    alignItems: "center",
    color: clTokens.okInk,
    display: "inline-flex",
    gap: "0.4375rem",
  },

  simStatusWarn: {
    color: clTokens.emberAccent,
  },

  simDot: {
    animationDuration: {
      default: "2s",
      [REDUCED_MOTION]: "0s",
    },
    animationIterationCount: "infinite",
    animationName: pulseKeyframes,
    backgroundColor: clTokens.ok,
    borderRadius: radii.full,
    display: "inline-block",
    height: "0.4375rem",
    width: "0.4375rem",
  },

  simDotDanger: {
    animationName: "none",
    backgroundColor: clTokens.danger,
  },

  simTopology: {
    display: "grid",
    gap: "0.625rem",
    gridTemplateColumns: "repeat(2, minmax(0, 1fr))",
    paddingBottom: "0.625rem",
    paddingInline: "1.125rem",
    paddingTop: "1rem",
  },

  simNode: {
    backgroundColor: clTokens.termSurface,
    borderColor: clTokens.termBorder,
    borderRadius: radii.md,
    borderStyle: "solid",
    borderWidth: 1,
    paddingBlock: "0.75rem",
    paddingInline: "0.875rem",
    transitionDuration: "200ms",
    transitionProperty: "border-color, background-color, opacity",
  },

  simNodeOwner: {
    borderColor: clTokens.brand,
  },

  simNodeDead: {
    backgroundColor: clTokens.dangerTint,
    borderColor: clTokens.danger,
    opacity: 0.72,
  },

  simNodeHead: {
    alignItems: "center",
    display: "flex",
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 600,
    justifyContent: "space-between",
    marginBottom: "0.375rem",
  },

  simNodeTag: {
    color: clTokens.termMuted,
    fontSize: "0.6875rem",
    fontWeight: 500,
  },

  simNodeTagActive: {
    color: clTokens.emberAccent,
  },

  simNodeTagDead: {
    color: clTokens.danger,
  },

  simNodeDetail: {
    color: clTokens.termMuted,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    lineHeight: 1.45,
    marginBlock: 0,
  },

  simBucket: {
    alignItems: "center",
    backgroundColor: clTokens.termSurface,
    borderColor: clTokens.termBorder,
    borderRadius: radii.md,
    borderStyle: "solid",
    borderWidth: 1,
    display: "flex",
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    justifyContent: "space-between",
    marginInline: "1.125rem",
    paddingBlock: "0.5rem",
    paddingInline: "0.875rem",
  },

  simBucketKey: {
    color: clTokens.termInk,
    fontWeight: 600,
  },

  simBucketMeta: {
    color: clTokens.termMuted,
    fontSize: "0.6875rem",
  },

  simSteps: {
    listStyleType: "none",
    marginBottom: 0,
    marginTop: "0.75rem",
    paddingBottom: "0.625rem",
    paddingInline: "1.125rem",
    paddingTop: 0,
  },

  simStep: {
    alignItems: "center",
    color: clTokens.termDim,
    display: "grid",
    gap: "0.625rem",
    gridTemplateColumns: "1rem minmax(0, 1fr) auto",
    minHeight: "1.875rem",
    transitionDuration: "180ms",
    transitionProperty: "color",
  },

  simStepDone: {
    color: clTokens.termMuted,
  },

  simStepActive: {
    color: clTokens.termInk,
    fontWeight: 500,
  },

  simStepFault: {
    color: clTokens.danger,
    fontWeight: 600,
  },

  simStepDot: {
    borderColor: "#46403a",
    borderRadius: radii.full,
    borderStyle: "solid",
    borderWidth: 1.5,
    display: "inline-block",
    height: "0.625rem",
    width: "0.625rem",
  },

  simStepDotDone: {
    backgroundColor: clTokens.ok,
    borderColor: clTokens.ok,
  },

  simStepDotActive: {
    backgroundColor: clTokens.brand,
    borderColor: clTokens.brand,
  },

  simStepDotFault: {
    backgroundColor: clTokens.danger,
    borderColor: clTokens.danger,
  },

  simStepTitle: {
    overflow: "hidden",
    textOverflow: "ellipsis",
    whiteSpace: "nowrap",
  },

  simStepTime: {
    color: clTokens.termDim,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontVariantNumeric: "tabular-nums",
  },

  simLogBox: {
    backgroundColor: "#0c0b0a",
    borderColor: clTokens.termBorder,
    borderRadius: radii.md,
    borderStyle: "solid",
    borderWidth: 1,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    lineHeight: 1.65,
    marginInline: "1.125rem",
    minHeight: "5.25rem",
    overflow: "hidden",
    paddingBlock: "0.625rem",
    paddingInline: "0.875rem",
  },

  simLogLine: {
    color: clTokens.termMuted,
    marginBlock: 0,
    overflow: "hidden",
    textOverflow: "ellipsis",
    whiteSpace: "nowrap",
  },

  simLogHighlight: {
    color: clTokens.okInk,
  },

  simLogError: {
    color: clTokens.danger,
  },

  simFoot: {
    alignItems: "center",
    borderTopColor: clTokens.termBorder,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    color: clTokens.termMuted,
    display: "flex",
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    justifyContent: "space-between",
    marginTop: "0.875rem",
    paddingBlock: "0.75rem",
    paddingInline: "1.125rem",
  },

  simControls: {
    display: "flex",
    gap: "0.5rem",
  },

  simBtn: {
    backgroundColor: "rgba(255, 255, 255, 0.08)",
    borderColor: clTokens.termBorder,
    borderRadius: radii.sm,
    borderStyle: "solid",
    borderWidth: 1,
    color: clTokens.termInk,
    cursor: "pointer",
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 500,
    paddingBlock: "0.25rem",
    paddingInline: "0.625rem",
    transitionDuration: "150ms",
    transitionProperty: "background-color, border-color",
  },

  /* Proof Metrics Strip */
  proofSection: {
    backgroundColor: clTokens.surface,
    borderTopColor: clTokens.line,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    paddingBlock: {
      default: "2.5rem",
      [LG]: "3rem",
    },
  },

  proofGrid: {
    display: "grid",
    gap: {
      default: "1.5rem",
      [LG]: "2rem",
    },
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [SM]: "repeat(2, minmax(0, 1fr))",
      [LG]: "repeat(4, minmax(0, 1fr))",
    },
    listStyleType: "none",
    marginBlock: 0,
    paddingInline: 0,
  },

  proofItem: {
    borderTopColor: clTokens.line,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    paddingTop: "1rem",
  },

  proofValue: {
    color: clTokens.ink,
    fontSize: "clamp(1.75rem, 2.8vw, 2.25rem)",
    fontVariantNumeric: "tabular-nums",
    fontWeight: 650,
    letterSpacing: "-0.03em",
    lineHeight: 1.1,
    marginBottom: "0.375rem",
    marginTop: 0,
  },

  proofLabel: {
    color: clTokens.ink,
    fontSize: "0.9375rem",
    fontWeight: 600,
    marginBottom: "0.25rem",
    marginTop: 0,
  },

  proofDesc: {
    color: clTokens.muted,
    fontSize: "0.875rem",
    lineHeight: 1.5,
    marginBlock: 0,
  },

  /* Split Section Header (Outer .ideas-intro / .pricing-intro inspired) */
  splitIntro: {
    alignItems: "end",
    display: "grid",
    gap: {
      default: "1.25rem",
      [LG]: "3.5rem",
    },
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "minmax(0, 1fr) minmax(0, 1fr)",
    },
    marginBottom: "2.5rem",
  },

  /* Use Cases Interactive Showcase */
  tabsListWrap: {
    display: "flex",
    flexWrap: "wrap",
    gap: "0.375rem",
    marginBottom: "1.75rem",
    maxWidth: "100%",
  },

  useCaseGrid: {
    alignItems: "start",
    display: "grid",
    gap: {
      default: "1.5rem",
      [LG]: "2.25rem",
    },
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "minmax(0, 5fr) minmax(0, 7fr)",
    },
  },

  useCaseCard: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.line,
    borderRadius: radii.xl,
    borderTopColor: clTokens.brand,
    borderTopWidth: 3,
    boxShadow: shadows.sm,
    gap: "1rem",
    paddingBlock: "1.75rem",
    paddingInline: "1.75rem",
  },

  useCaseBullets: {
    display: "flex",
    flexDirection: "column",
    gap: "0.625rem",
    listStyleType: "none",
    marginBlock: 0,
    paddingInline: 0,
  },

  useCaseBullet: {
    color: clTokens.muted,
    display: "flex",
    fontSize: "0.9375rem",
    gap: "0.625rem",
    lineHeight: 1.5,
  },

  bulletMark: {
    color: clTokens.brand,
    flexShrink: 0,
    fontWeight: 700,
  },

  codeCard: {
    backgroundColor: clTokens.termBg,
    borderColor: clTokens.termBorder,
    borderRadius: radii.xl,
    borderStyle: "solid",
    borderWidth: 1,
    boxShadow: shadows.md,
    overflow: "hidden",
  },

  codeBar: {
    alignItems: "center",
    borderBottomColor: clTokens.termBorder,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
    color: clTokens.termMuted,
    display: "flex",
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    justifyContent: "space-between",
    paddingBlock: "0.625rem",
    paddingInline: "1rem",
  },

  codePre: {
    color: clTokens.termInk,
    fontFamily: fonts.mono,
    fontSize: "0.8125rem",
    lineHeight: 1.65,
    marginBlock: 0,
    overflowX: "auto",
    paddingBlock: "1.125rem",
    paddingInline: "1.25rem",
  },

  /* Bold Full-Bleed Dark Ember Band ("From laptop to fleet" — Outer .how inspired) */
  emberSection: {
    backgroundColor: clTokens.emberBg,
    color: clTokens.emberInk,
    paddingBlock: {
      default: "4.5rem",
      [LG]: "6.5rem",
    },
  },

  emberKicker: {
    color: clTokens.emberAccent,
    fontSize: "0.75rem",
    fontWeight: 700,
    letterSpacing: "0.12em",
    marginBottom: "0.75rem",
    marginTop: 0,
    textTransform: "uppercase",
  },

  emberH2: {
    color: clTokens.emberInk,
    fontSize: "clamp(1.875rem, 3.8vw, 3rem)",
    fontWeight: 650,
    letterSpacing: "-0.03em",
    lineHeight: 1.06,
    marginBottom: 0,
    marginTop: 0,
    maxWidth: "20ch",
    textWrap: "balance",
  },

  emberLede: {
    color: clTokens.emberMuted,
    fontSize: "1.125rem",
    lineHeight: 1.5,
    marginBottom: 0,
    marginTop: "1rem",
    maxWidth: "46ch",
  },

  stepsGrid: {
    display: "grid",
    gap: {
      default: "2.5rem",
      [LG]: "2.25rem",
    },
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "repeat(3, minmax(0, 1fr))",
    },
    listStyleType: "none",
    marginBottom: 0,
    marginTop: "3.25rem",
    paddingInline: 0,
  },

  stepItem: {
    borderTopColor: clTokens.emberLine,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    display: "flex",
    flexDirection: "column",
    paddingTop: "1.5rem",
  },

  stepNum: {
    color: "rgba(255, 122, 82, 0.72)",
    display: "block",
    fontFamily: fonts.mono,
    fontSize: "clamp(2rem, 3vw, 2.75rem)",
    fontVariantNumeric: "tabular-nums",
    fontWeight: 300,
    letterSpacing: "-0.04em",
    lineHeight: 1,
    marginBottom: "1.25rem",
  },

  stepTitle: {
    color: clTokens.emberInk,
    fontSize: "1.375rem",
    fontWeight: 600,
    letterSpacing: "-0.02em",
    lineHeight: 1.2,
    marginBottom: "0.625rem",
    marginTop: 0,
  },

  stepBody: {
    color: clTokens.emberMuted,
    fontSize: "0.9375rem",
    lineHeight: 1.6,
    marginBottom: "1.125rem",
    marginTop: 0,
  },

  stepPre: {
    backgroundColor: "rgba(0, 0, 0, 0.36)",
    borderColor: clTokens.emberLine,
    borderRadius: radii.md,
    borderStyle: "solid",
    borderWidth: 1,
    color: clTokens.emberInk,
    fontFamily: fonts.mono,
    fontSize: "0.8125rem",
    lineHeight: 1.6,
    marginBottom: "1rem",
    marginTop: "auto",
    overflowX: "auto",
    paddingBlock: "0.875rem",
    paddingInline: "1rem",
  },

  stepLink: {
    color: clTokens.emberAccent,
    fontSize: "0.875rem",
    fontWeight: 600,
    textDecoration: "underline",
    textUnderlineOffset: "3px",
  },

  /* 2-Column Editorial Spec Grid (Outer .included-grid / .spec inspired) */
  specLayout: {
    alignItems: "start",
    display: "grid",
    gap: {
      default: "2.5rem",
      [LG]: "4.5rem",
    },
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "minmax(0, 0.78fr) minmax(0, 1.22fr)",
    },
  },

  specList: {
    columnGap: "2.25rem",
    display: "grid",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [SM]: "repeat(2, minmax(0, 1fr))",
    },
    marginBlock: 0,
  },

  specListSingle: {
    display: "grid",
    gridTemplateColumns: "minmax(0, 1fr)",
    marginBlock: 0,
  },

  specRow: {
    borderTopColor: clTokens.line,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    paddingBottom: "1.25rem",
    paddingTop: "1.125rem",
  },

  specTerm: {
    color: clTokens.ink,
    fontSize: "1rem",
    fontWeight: 600,
    marginBlock: 0,
  },

  specDesc: {
    color: clTokens.muted,
    fontSize: "0.9375rem",
    lineHeight: 1.55,
    marginBottom: 0,
    marginLeft: 0,
    marginTop: "0.375rem",
  },

  /* Comparison Table */
  compareWrap: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.line,
    borderRadius: radii.xl,
    borderStyle: "solid",
    borderWidth: 1,
    boxShadow: shadows.sm,
    overflowX: "auto",
  },

  compareTable: {
    minWidth: "42rem",
  },

  compareHeadCell: {
    fontSize: "0.875rem",
    fontWeight: 650,
    paddingBlock: "1rem",
    paddingInline: "1.25rem",
    whiteSpace: "normal",
  },

  compareCelloCol: {
    backgroundColor: clTokens.compareHighlight,
    color: clTokens.ink,
    fontWeight: 600,
  },

  compareCelloHead: {
    backgroundColor: clTokens.compareHighlight,
    color: clTokens.brandDeep,
    fontWeight: 700,
  },

  compareCell: {
    color: clTokens.muted,
    fontSize: "0.875rem",
    lineHeight: 1.5,
    paddingBlock: "0.9375rem",
    paddingInline: "1.25rem",
    verticalAlign: "top",
    whiteSpace: "normal",
  },

  compareRowHead: {
    color: clTokens.ink,
    fontSize: "0.875rem",
    fontWeight: 600,
    paddingBlock: "0.9375rem",
    paddingInline: "1.25rem",
    verticalAlign: "top",
    whiteSpace: "normal",
    width: "22%",
  },

  /* Verification Pillars below table */
  pillarsGrid: {
    display: "grid",
    gap: "1.25rem",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "repeat(3, minmax(0, 1fr))",
    },
    listStyleType: "none",
    marginBottom: 0,
    marginTop: "2.25rem",
    paddingInline: 0,
  },

  pillarCard: {
    backgroundColor: clTokens.paper,
    borderColor: clTokens.line,
    borderRadius: radii.lg,
    gap: "0.625rem",
    paddingBlock: "1.375rem",
    paddingInline: "1.5rem",
  },

  pillarTitle: {
    color: clTokens.ink,
    fontSize: "1.0625rem",
    fontWeight: 650,
    letterSpacing: "-0.015em",
    marginBlock: 0,
  },

  pillarText: {
    color: clTokens.muted,
    fontSize: "0.9375rem",
    lineHeight: 1.55,
    marginBlock: 0,
  },

  /* Closing Band (Outer .closing inspired) */
  closingSection: {
    backgroundColor: clTokens.closingBg,
    color: clTokens.closingInk,
    overflow: "hidden",
    paddingBlock: {
      default: "4.5rem",
      [LG]: "6.5rem",
    },
    position: "relative",
  },

  closingMark: {
    height: "auto",
    opacity: 0.16,
    pointerEvents: "none",
    position: "absolute",
    right: {
      default: "-4.5rem",
      [LG]: "-3rem",
    },
    top: {
      default: "-3.5rem",
      [LG]: "50%",
    },
    transform: {
      default: "none",
      [LG]: "translateY(-50%)",
    },
    userSelect: "none",
    width: {
      default: "14rem",
      [LG]: "26rem",
    },
  },

  closingInner: {
    position: "relative",
    zIndex: 1,
  },

  closingTitle: {
    color: clTokens.closingInk,
    fontSize: "clamp(2.25rem, 5vw, 3.75rem)",
    fontWeight: 650,
    letterSpacing: "-0.035em",
    lineHeight: 1.05,
    marginBottom: "2rem",
    marginTop: 0,
    textWrap: "balance",
  },

  closingAccent: {
    color: clTokens.closingAccent,
    display: "block",
  },

  closingActions: {
    alignItems: "center",
    display: "flex",
    flexWrap: "wrap",
    gap: "0.75rem",
  },

  closingGhost: {
    backgroundColor: "transparent",
    borderColor: "rgba(246, 242, 234, 0.34)",
    color: clTokens.closingInk,
    fontWeight: 600,
    height: "3rem",
    paddingInline: "1.25rem",
  },

  closingFacts: {
    borderTopColor: clTokens.closingLine,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    color: clTokens.closingMuted,
    display: "grid",
    fontSize: "0.875rem",
    gap: "1.125rem 2rem",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [SM]: "repeat(2, minmax(0, 1fr))",
      [LG]: "repeat(4, minmax(0, 1fr))",
    },
    lineHeight: 1.5,
    listStyleType: "none",
    marginBottom: 0,
    marginTop: "3.75rem",
    paddingInline: 0,
    paddingTop: "1.5rem",
  },

  /* Utility */
  ctaRowTight: {
    display: "flex",
    flexWrap: "wrap",
    gap: "1rem",
    marginTop: "1.5rem",
  },

  hoverLift: {
    transitionDuration: "180ms",
    transitionProperty: "border-color, transform",
    transitionTimingFunction: motion.easeOut,
    borderColor: {
      default: clTokens.line,
      ":hover": {
        default: null,
        [FINE_HOVER]: colors.ring,
      },
    },
  },
});

export function sx(...styles: Parameters<typeof stylex.props>): string {
  return stylex.props(...styles).className ?? "";
}

export function join(...parts: Array<string | false | null | undefined>): string {
  return parts.filter(Boolean).join(" ");
}
