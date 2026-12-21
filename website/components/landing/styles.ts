import * as stylex from "@stylexjs/stylex";
import { fonts, motion, radii, shadows } from "coatx/tokens.stylex";
import { clTokens } from "./tokens.stylex";

const LG = "@media (min-width: 64rem)";
const MD = "@media (min-width: 48rem)";
const SM = "@media (min-width: 40rem)";
const FINE_HOVER = "@media (hover: hover) and (pointer: fine)";

export const s = stylex.create({
  page: {
    backgroundColor: clTokens.bg,
    color: clTokens.ink,
    fontFamily: fonts.sans,
    fontSize: "0.9375rem",
    lineHeight: 1.6,
    minHeight: "100vh",
    overflowX: "clip",
  },

  /* Header */
  header: {
    backdropFilter: "blur(12px)",
    backgroundColor: clTokens.bg,
    borderBottomColor: clTokens.border,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
    position: "sticky",
    top: 0,
    zIndex: 40,
  },

  headerInner: {
    alignItems: "center",
    display: "flex",
    gap: "1.5rem",
    height: "3.75rem",
    marginInline: "auto",
    maxWidth: "70rem",
    paddingInline: {
      default: "1.25rem",
      [MD]: "2rem",
    },
  },

  brand: {
    alignItems: "center",
    color: clTokens.ink,
    display: "inline-flex",
    fontSize: "0.9375rem",
    fontWeight: 650,
    gap: "0.5rem",
    letterSpacing: "-0.02em",
    textDecoration: "none",
  },

  nav: {
    alignItems: "center",
    display: {
      default: "none",
      [MD]: "flex",
    },
    gap: "1.5rem",
  },

  navLink: {
    color: {
      default: clTokens.muted,
      ":hover": {
        default: null,
        [FINE_HOVER]: clTokens.ink,
      },
    },
    fontSize: "0.875rem",
    fontWeight: 500,
    textDecoration: "none",
    transitionDuration: "140ms",
    transitionProperty: "color",
  },

  headerEnd: {
    alignItems: "center",
    display: "flex",
    gap: "0.5rem",
    marginLeft: "auto",
  },

  iconLink: {
    alignItems: "center",
    borderRadius: radii.md,
    color: {
      default: clTokens.muted,
      ":hover": {
        default: null,
        [FINE_HOVER]: clTokens.ink,
      },
    },
    display: "inline-flex",
    height: "2rem",
    justifyContent: "center",
    textDecoration: "none",
    width: "2rem",
  },

  /* Release announcement bar */
  announce: {
    backgroundColor: clTokens.brandTint,
    borderBottomColor: clTokens.brandBorder,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
  },

  announceInner: {
    alignItems: "center",
    display: "flex",
    gap: "0.625rem",
    justifyContent: "center",
    marginInline: "auto",
    maxWidth: "70rem",
    paddingBlock: "0.5rem",
    paddingInline: {
      default: "1.25rem",
      [MD]: "2rem",
    },
  },

  announceText: {
    color: clTokens.ink,
    fontSize: "0.8125rem",
    fontWeight: 500,
    overflow: "hidden",
    textOverflow: "ellipsis",
    whiteSpace: {
      default: "normal",
      [MD]: "nowrap",
    },
  },

  announceLink: {
    color: clTokens.brandDeep,
    flexShrink: 0,
    fontSize: "0.8125rem",
    fontWeight: 650,
    textDecoration: "none",
    whiteSpace: "nowrap",
  },
  announceInlineLink: {
    color: clTokens.brandDeep,
    fontWeight: 650,
    textDecoration: {
      default: "none",
      ":hover": {
        default: null,
        [FINE_HOVER]: "underline",
      },
    },
    textUnderlineOffset: "2px",
  },

  themeBtn: {
    alignItems: "center",
    backgroundColor: "transparent",
    borderWidth: 0,
    color: {
      default: clTokens.muted,
      ":hover": {
        default: null,
        [FINE_HOVER]: clTokens.ink,
      },
    },
    cursor: "pointer",
    display: "inline-flex",
    height: "2rem",
    justifyContent: "center",
    paddingBlock: 0,
    paddingInline: 0,
    width: "2rem",
  },

  /* Container */
  wrap: {
    marginInline: "auto",
    maxWidth: "70rem",
    paddingInline: {
      default: "1.25rem",
      [MD]: "2rem",
    },
  },

  section: {
    paddingBlock: {
      default: "3.75rem",
      [LG]: "5.25rem",
    },
  },

  sectionDivider: {
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
  },

  /* Centered Editorial Hero */
  heroSection: {
    paddingBottom: {
      default: "3.5rem",
      [LG]: "4.75rem",
    },
    paddingTop: {
      default: "3.25rem",
      [LG]: "5rem",
    },
  },

  heroHead: {
    alignItems: "center",
    display: "flex",
    flexDirection: "column",
    marginInline: "auto",
    maxWidth: "48rem",
    textAlign: "center",
  },

  eyebrowPill: {
    backgroundColor: clTokens.brandTint,
    borderColor: clTokens.brandBorder,
    color: clTokens.brandDeep,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 600,
    marginBottom: "1.5rem",
    paddingBlock: "0.25rem",
    paddingInline: "0.75rem",
  },

  h1: {
    color: clTokens.ink,
    fontSize: "clamp(2.35rem, 5vw, 3.875rem)",
    fontWeight: 650,
    letterSpacing: "-0.038em",
    lineHeight: 1.05,
    marginBlock: 0,
    textWrap: "balance",
  },

  heroLede: {
    color: clTokens.muted,
    fontSize: {
      default: "1rem",
      [MD]: "1.125rem",
    },
    lineHeight: 1.6,
    marginBottom: "2rem",
    marginTop: "1.25rem",
    maxWidth: "56ch",
    textWrap: "pretty",
  },

  heroActions: {
    alignItems: "center",
    display: "flex",
    flexWrap: "wrap",
    gap: "0.75rem",
    justifyContent: "center",
  },

  btnBrand: {
    backgroundColor: {
      default: clTokens.brand,
      ":hover": {
        default: null,
        [FINE_HOVER]: clTokens.brandHover,
      },
    },
    borderColor: clTokens.brand,
    color: "#ffffff",
    fontWeight: 600,
    height: "2.75rem",
    paddingInline: "1.375rem",
  },

  btnOutline: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.borderStrong,
    color: clTokens.ink,
    fontWeight: 550,
    height: "2.75rem",
    paddingInline: "1.25rem",
  },

  /* Compact Centered Install Strip */
  installStrip: {
    alignItems: "center",
    backgroundColor: clTokens.surface,
    borderColor: clTokens.borderStrong,
    borderRadius: radii.lg,
    borderStyle: "solid",
    borderWidth: 1,
    boxShadow: shadows.xs,
    display: "grid",
    gridTemplateColumns: {
      default: "minmax(0, 1fr) auto",
      [SM]: "auto minmax(0, 1fr) auto",
    },
    marginInline: "auto",
    marginTop: "1.5rem",
    maxWidth: "38rem",
    overflow: "hidden",
    width: "100%",
  },

  installTabs: {
    alignItems: "center",
    backgroundColor: clTokens.surfaceMuted,
    borderBottomColor: clTokens.border,
    borderBottomStyle: "solid",
    borderBottomWidth: {
      default: 1,
      [SM]: 0,
    },
    borderRightColor: clTokens.border,
    borderRightStyle: "solid",
    borderRightWidth: {
      default: 0,
      [SM]: 1,
    },
    display: "flex",
    gridColumn: {
      default: "1 / -1",
      [SM]: "auto",
    },
    justifyContent: {
      default: "center",
      [SM]: "flex-start",
    },
    paddingBlock: "0.25rem",
    paddingInline: "0.5rem",
  },

  installPre: {
    alignSelf: "center",
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: {
      default: "0.75rem",
      [SM]: "0.8125rem",
    },
    marginBlock: 0,
    overflowX: "auto",
    paddingBlock: "0.5rem",
    paddingInline: {
      default: "0.375rem",
      [SM]: "0.875rem",
    },
    textAlign: "left",
    whiteSpace: "nowrap",
  },

  installDollar: {
    color: clTokens.brandDeep,
    marginRight: {
      default: "0.3125rem",
      [SM]: "0.5rem",
    },
    userSelect: "none",
  },

  installCopyBtn: {
    backgroundColor: "transparent",
    borderBottomWidth: 0,
    borderLeftColor: clTokens.border,
    borderLeftStyle: "solid",
    borderLeftWidth: 1,
    borderRightWidth: 0,
    borderTopWidth: 0,
    color: {
      default: clTokens.muted,
      ":hover": {
        default: null,
        [FINE_HOVER]: clTokens.ink,
      },
    },
    cursor: "pointer",
    flexShrink: 0,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 600,
    height: "2.75rem",
    minWidth: {
      default: "3rem",
      [SM]: "4.75rem",
    },
    paddingInline: {
      default: "0.5rem",
      [SM]: "0.75rem",
    },
  },

  heroFootNote: {
    color: clTokens.soft,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    marginBottom: 0,
    marginTop: "0.875rem",
  },

  /* Original 4-Stage Request Lifecycle Pipeline Card */
  pipelineCard: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.border,
    borderRadius: radii.xl,
    borderStyle: "solid",
    borderWidth: 1,
    boxShadow: shadows.sm,
    marginTop: "3.25rem",
    overflow: "hidden",
  },

  pipelineBar: {
    alignItems: "center",
    backgroundColor: clTokens.surfaceMuted,
    borderBottomColor: clTokens.border,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
    display: "flex",
    flexWrap: "wrap",
    gap: "0.5rem 1rem",
    justifyContent: "space-between",
    paddingBlock: "0.75rem",
    paddingInline: "1.25rem",
  },

  pipelineTitle: {
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 600,
    marginBlock: 0,
  },

  pipelineBadge: {
    color: clTokens.muted,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
  },

  pipelineGrid: {
    backgroundColor: clTokens.border,
    display: "grid",
    gap: "1px",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [SM]: "repeat(2, minmax(0, 1fr))",
      [LG]: "repeat(4, minmax(0, 1fr))",
    },
  },

  pipelineStage: {
    backgroundColor: clTokens.surface,
    display: "flex",
    flexDirection: "column",
    gap: "0.5rem",
    paddingBlock: "1.375rem",
    paddingInline: "1.375rem",
  },

  stageHead: {
    alignItems: "center",
    display: "flex",
    justifyContent: "space-between",
  },

  stageStep: {
    color: clTokens.brandDeep,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 700,
  },

  stageMetric: {
    backgroundColor: clTokens.surfaceMuted,
    borderColor: clTokens.border,
    borderRadius: radii.sm,
    borderStyle: "solid",
    borderWidth: 1,
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.6875rem",
    fontWeight: 600,
    paddingBlock: "0.125rem",
    paddingInline: "0.4375rem",
  },

  stageTitle: {
    color: clTokens.ink,
    fontSize: "0.9375rem",
    fontWeight: 650,
    marginBlock: 0,
  },

  stageDesc: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.55,
    marginBlock: 0,
  },

  stageCode: {
    color: clTokens.soft,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    marginTop: "auto",
    paddingTop: "0.5rem",
  },

  pipelineFooter: {
    backgroundColor: clTokens.surfaceMuted,
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    display: "flex",
    flexWrap: "wrap",
    gap: "0.75rem 2rem",
    justifyContent: "space-between",
    paddingBlock: "0.875rem",
    paddingInline: "1.375rem",
  },

  pipelineStat: {
    alignItems: "baseline",
    display: "inline-flex",
    gap: "0.375rem",
  },

  statVal: {
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.875rem",
    fontWeight: 700,
    fontVariantNumeric: "tabular-nums",
  },

  statLbl: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
  },

  /* Shared Typography */
  kicker: {
    color: clTokens.brandDeep,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 600,
    letterSpacing: "0.06em",
    marginBottom: "0.5rem",
    marginTop: 0,
    textTransform: "uppercase",
  },

  h2: {
    color: clTokens.ink,
    fontSize: "clamp(1.625rem, 3vw, 2.25rem)",
    fontWeight: 650,
    letterSpacing: "-0.03em",
    lineHeight: 1.12,
    marginBlock: 0,
    textWrap: "balance",
  },

  h3: {
    color: clTokens.ink,
    fontSize: "1rem",
    fontWeight: 650,
    letterSpacing: "-0.015em",
    lineHeight: 1.3,
    marginBottom: "0.375rem",
    marginTop: 0,
  },

  lede: {
    color: clTokens.muted,
    fontSize: "1rem",
    lineHeight: 1.6,
    marginBottom: 0,
    marginTop: "0.625rem",
    maxWidth: "56ch",
  },

  inlineCode: {
    backgroundColor: clTokens.surfaceMuted,
    borderColor: clTokens.border,
    borderRadius: radii.xs,
    borderStyle: "solid",
    borderWidth: 1,
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.85em",
    paddingBlock: "0.06em",
    paddingInline: "0.3em",
  },

  link: {
    color: clTokens.brandDeep,
    fontWeight: 550,
    textDecoration: "underline",
    textDecorationThickness: "1px",
    textUnderlineOffset: "3px",
    whiteSpace: "nowrap",
  },

  sectionTopRow: {
    alignItems: {
      default: "flex-start",
      [MD]: "flex-end",
    },
    display: "flex",
    flexDirection: {
      default: "column",
      [MD]: "row",
    },
    gap: "1rem",
    justifyContent: "space-between",
    marginBottom: "2rem",
  },

  /* Tabbed Code Workbench */
  tabsBar: {
    display: "flex",
    flexWrap: "wrap",
    gap: "0.25rem",
    marginBottom: "1.25rem",
    maxWidth: "100%",
  },

  workbenchCard: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.border,
    borderRadius: radii.xl,
    borderStyle: "solid",
    borderWidth: 1,
    boxShadow: shadows.sm,
    display: "grid",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "minmax(0, 1.45fr) minmax(0, 0.85fr)",
    },
    overflow: "hidden",
  },

  workbenchCodeCol: {
    backgroundColor: clTokens.codeBg,
    borderRightColor: {
      default: "transparent",
      [LG]: clTokens.border,
    },
    borderRightStyle: "solid",
    borderRightWidth: {
      default: 0,
      [LG]: 1,
    },
    display: "flex",
    flexDirection: "column",
  },

  codeHead: {
    alignItems: "center",
    backgroundColor: clTokens.surfaceMuted,
    borderBottomColor: clTokens.border,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
    color: clTokens.muted,
    display: "flex",
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    justifyContent: "space-between",
    paddingBlock: "0.5rem",
    paddingInline: "1.125rem",
  },

  codeCopyBtn: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.border,
    borderRadius: radii.sm,
    borderStyle: "solid",
    borderWidth: 1,
    color: {
      default: clTokens.muted,
      ":hover": {
        default: null,
        [FINE_HOVER]: clTokens.ink,
      },
    },
    cursor: "pointer",
    fontFamily: fonts.mono,
    fontSize: "0.6875rem",
    paddingBlock: "0.1875rem",
    paddingInline: "0.5rem",
  },

  codePre: {
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.8125rem",
    lineHeight: 1.65,
    marginBlock: 0,
    overflowX: "auto",
    paddingBlock: "1.125rem",
    paddingInline: "1.25rem",
  },

  workbenchNotes: {
    borderTopColor: {
      default: clTokens.border,
      [LG]: "transparent",
    },
    borderTopStyle: "solid",
    borderTopWidth: {
      default: 1,
      [LG]: 0,
    },
    display: "flex",
    flexDirection: "column",
    gap: "1rem",
    paddingBlock: "1.5rem",
    paddingInline: "1.5rem",
  },

  noteList: {
    display: "flex",
    flexDirection: "column",
    gap: "0.75rem",
    listStyleType: "none",
    marginBlock: 0,
    paddingInline: 0,
  },

  noteItem: {
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    color: clTokens.muted,
    fontSize: "0.875rem",
    lineHeight: 1.55,
    paddingTop: "0.75rem",
  },

  noteLead: {
    color: clTokens.ink,
    display: "block",
    fontWeight: 600,
    marginBottom: "0.125rem",
  },

  /* 3-Layer Stack Directory */
  dirGrid: {
    display: "grid",
    gap: "1.25rem",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "repeat(3, minmax(0, 1fr))",
    },
  },

  dirCard: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.border,
    borderRadius: radii.xl,
    borderStyle: "solid",
    borderWidth: 1,
    display: "flex",
    flexDirection: "column",
    paddingBlock: "1.5rem",
    paddingInline: "1.5rem",
  },

  dirTitle: {
    borderBottomColor: clTokens.border,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
    color: clTokens.ink,
    fontSize: "1rem",
    fontWeight: 650,
    marginBottom: "1rem",
    marginTop: 0,
    paddingBottom: "0.75rem",
  },

  dirList: {
    display: "flex",
    flexDirection: "column",
    gap: "0.75rem",
    listStyleType: "none",
    marginBlock: 0,
    paddingInline: 0,
  },

  dirItem: {
    display: "flex",
    flexDirection: "column",
    gap: "0.125rem",
  },

  dirItemHead: {
    alignItems: "center",
    display: "flex",
    gap: "0.5rem",
    justifyContent: "space-between",
  },

  dirItemLink: {
    color: {
      default: clTokens.ink,
      ":hover": {
        default: null,
        [FINE_HOVER]: clTokens.brandDeep,
      },
    },
    fontSize: "0.875rem",
    fontWeight: 600,
    textDecoration: "none",
  },

  dirItemDesc: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.5,
    marginBlock: 0,
  },

  unsupportedBar: {
    backgroundColor: clTokens.surfaceMuted,
    borderColor: clTokens.border,
    borderRadius: radii.lg,
    borderStyle: "solid",
    borderWidth: 1,
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.6,
    marginTop: "1.25rem",
    paddingBlock: "0.875rem",
    paddingInline: "1.125rem",
  },

  /* Tail Ledger + Verification Stack */
  benchChartWrap: {
    backgroundColor: "#fafaf8",
    borderColor: clTokens.border,
    borderRadius: radii.xl,
    borderStyle: "solid",
    borderWidth: 1,
    marginBottom: "1.5rem",
    overflow: "hidden",
  },

  benchChartImg: {
    display: "block",
    height: "auto",
    width: "100%",
  },

  benchSplit: {
    alignItems: "start",
    display: "grid",
    gap: "1.5rem",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "minmax(0, 1.35fr) minmax(0, 0.9fr)",
    },
  },

  ledgerCard: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.border,
    borderRadius: radii.xl,
    borderStyle: "solid",
    borderWidth: 1,
    overflowX: "auto",
  },

  ledgerHead: {
    fontSize: "0.75rem",
    fontWeight: 650,
    letterSpacing: "0.04em",
    paddingBlock: "0.75rem",
    paddingInline: "1rem",
    textTransform: "uppercase",
    whiteSpace: "nowrap",
  },

  ledgerCell: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.5,
    paddingBlock: "0.875rem",
    paddingInline: "1rem",
    verticalAlign: "top",
    whiteSpace: "normal",
  },

  ledgerMetric: {
    color: clTokens.ink,
    fontWeight: 600,
    textAlign: "left",
  },

  ledgerVal: {
    color: clTokens.brandDeep,
    fontFamily: fonts.mono,
    fontSize: "0.875rem",
    fontVariantNumeric: "tabular-nums",
    fontWeight: 700,
    whiteSpace: "nowrap",
  },

  verifyStack: {
    display: "flex",
    flexDirection: "column",
    gap: "0.875rem",
  },

  verifyItem: {
    backgroundColor: clTokens.surface,
    borderColor: clTokens.border,
    borderRadius: radii.lg,
    borderStyle: "solid",
    borderWidth: 1,
    paddingBlock: "1.125rem",
    paddingInline: "1.25rem",
  },

  verifyDesc: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.55,
    marginBlock: 0,
  },

  /* FAQ */
  faqList: {
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    marginTop: "1.75rem",
  },

  faqItem: {
    borderBottomColor: clTokens.border,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
  },

  faqSummary: {
    alignItems: "center",
    color: clTokens.ink,
    cursor: "pointer",
    display: "flex",
    fontSize: "0.9375rem",
    fontWeight: 600,
    gap: "1rem",
    justifyContent: "space-between",
    paddingBlock: "1.125rem",
  },

  faqPlus: {
    color: clTokens.soft,
    flexShrink: 0,
    fontFamily: fonts.mono,
    fontSize: "1.25rem",
    lineHeight: 1,
    transitionDuration: "180ms",
    transitionProperty: "transform",
    transitionTimingFunction: motion.easeOut,
  },

  faqAnswer: {
    color: clTokens.muted,
    fontSize: "0.875rem",
    lineHeight: 1.65,
    marginBlock: 0,
    maxWidth: "70ch",
    paddingBottom: "1.25rem",
  },

  /* Clean Subtle Closing Card (NOT black banner) */
  closingCard: {
    alignItems: {
      default: "flex-start",
      [MD]: "center",
    },
    backgroundColor: clTokens.surface,
    borderColor: clTokens.borderStrong,
    borderRadius: radii.xl,
    borderStyle: "solid",
    borderTopColor: clTokens.brand,
    borderTopWidth: 3,
    borderWidth: 1,
    display: "flex",
    flexDirection: {
      default: "column",
      [MD]: "row",
    },
    gap: "1.5rem",
    justifyContent: "space-between",
    paddingBlock: "2.25rem",
    paddingInline: {
      default: "1.5rem",
      [MD]: "2.5rem",
    },
  },

  closingTitle: {
    color: clTokens.ink,
    fontSize: "clamp(1.375rem, 2.5vw, 1.875rem)",
    fontWeight: 650,
    letterSpacing: "-0.025em",
    lineHeight: 1.15,
    marginBottom: "0.375rem",
    marginTop: 0,
  },

  closingSub: {
    color: clTokens.muted,
    fontSize: "0.9375rem",
    marginBlock: 0,
  },

  closingActions: {
    display: "flex",
    flexShrink: 0,
    flexWrap: "wrap",
    gap: "0.75rem",
  },

  /* Footer */
  footer: {
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    marginTop: "2rem",
  },

  footerInner: {
    display: "grid",
    gap: "2rem",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [SM]: "repeat(2, minmax(0, 1fr))",
      [LG]: "1.6fr 1fr 1fr 1fr",
    },
    marginInline: "auto",
    maxWidth: "70rem",
    paddingBlock: "3rem",
    paddingInline: {
      default: "1.25rem",
      [MD]: "2rem",
    },
  },

  footerColTitle: {
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 600,
    letterSpacing: "0.06em",
    marginBottom: "0.75rem",
    marginTop: 0,
    textTransform: "uppercase",
  },

  footerList: {
    display: "flex",
    flexDirection: "column",
    gap: "0.5rem",
    listStyleType: "none",
    marginBlock: 0,
    paddingInline: 0,
  },

  footerLink: {
    color: {
      default: clTokens.muted,
      ":hover": {
        default: null,
        [FINE_HOVER]: clTokens.ink,
      },
    },
    fontSize: "0.875rem",
    textDecoration: "none",
  },

  footerNote: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.55,
    marginBottom: 0,
    marginTop: "0.75rem",
    maxWidth: "34ch",
  },

  footerBottom: {
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    color: clTokens.soft,
    display: "flex",
    flexWrap: "wrap",
    fontSize: "0.8125rem",
    gap: "0.5rem 1.5rem",
    justifyContent: "space-between",
    marginInline: "auto",
    maxWidth: "70rem",
    paddingBlock: "1.25rem",
    paddingInline: {
      default: "1.25rem",
      [MD]: "2rem",
    },
  },

  /* Syntax */
  synKey: { color: clTokens.synKey },
  synStr: { color: clTokens.synStr },
  synKw: { color: clTokens.synKw },
  synNum: { color: clTokens.synNum },
  synComment: { color: clTokens.synComment },
});

export function sx(...styles: Parameters<typeof stylex.props>): string {
  return stylex.props(...styles).className ?? "";
}

export function join(...parts: Array<string | false | null | undefined>): string {
  return parts.filter(Boolean).join(" ");
}
