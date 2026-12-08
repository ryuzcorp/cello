import * as stylex from "@stylexjs/stylex";
import { fonts, motion, radii } from "coatx/tokens.stylex";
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

  /* Sticky Top Nav aligned to the 1200px architectural frame */
  header: {
    backdropFilter: "blur(10px)",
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
    height: "3.5rem",
    marginInline: "auto",
    maxWidth: "75rem",
    paddingInline: {
      default: "1rem",
      [MD]: "1.5rem",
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
    transitionDuration: "140ms",
    transitionProperty: "color, background-color",
    width: "2rem",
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

  /* Architectural Blueprint Outer Frame (workerd.dev inspired) */
  frame: {
    borderLeftColor: {
      default: "transparent",
      [LG]: clTokens.border,
    },
    borderLeftStyle: "solid",
    borderLeftWidth: {
      default: 0,
      [LG]: 1,
    },
    borderRightColor: {
      default: "transparent",
      [LG]: clTokens.border,
    },
    borderRightStyle: "solid",
    borderRightWidth: {
      default: 0,
      [LG]: 1,
    },
    marginInline: "auto",
    maxWidth: "75rem",
  },

  band: {
    borderBottomColor: clTokens.border,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
  },

  bandPad: {
    paddingBlock: {
      default: "3rem",
      [LG]: "4.25rem",
    },
    paddingInline: {
      default: "1.25rem",
      [MD]: "2.5rem",
      [LG]: "3.25rem",
    },
  },

  /* Hero 2-col split */
  heroGrid: {
    display: "grid",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "minmax(0, 1.12fr) minmax(0, 0.88fr)",
    },
  },

  heroLeft: {
    borderRightColor: {
      default: "transparent",
      [LG]: clTokens.border,
    },
    borderRightStyle: "solid",
    borderRightWidth: {
      default: 0,
      [LG]: 1,
    },
    paddingBlock: {
      default: "2.75rem",
      [LG]: "4.5rem",
    },
    paddingInline: {
      default: "1.25rem",
      [MD]: "2.5rem",
      [LG]: "3.25rem",
    },
  },

  heroRight: {
    alignItems: "center",
    backgroundColor: clTokens.bgSubtle,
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
    justifyContent: "center",
    paddingBlock: {
      default: "2.25rem",
      [LG]: "2.5rem",
    },
    paddingInline: {
      default: "1.25rem",
      [MD]: "2rem",
    },
  },

  eyebrow: {
    alignItems: "center",
    color: clTokens.soft,
    display: "flex",
    flexWrap: "wrap",
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    gap: "0.5rem",
    marginBottom: "1.25rem",
    marginTop: 0,
  },

  eyebrowPill: {
    backgroundColor: clTokens.brandTint,
    borderColor: clTokens.brandBorder,
    color: clTokens.brandDeep,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 600,
  },

  h1: {
    color: clTokens.ink,
    fontSize: "clamp(2.35rem, 4.4vw, 3.625rem)",
    fontWeight: 650,
    letterSpacing: "-0.035em",
    lineHeight: 1.04,
    marginBottom: 0,
    marginTop: 0,
    maxWidth: "14ch",
    textWrap: "balance",
  },

  heroLede: {
    color: clTokens.muted,
    fontSize: {
      default: "1rem",
      [MD]: "1.0625rem",
    },
    lineHeight: 1.6,
    marginBottom: "1.75rem",
    marginTop: "1.25rem",
    maxWidth: "52ch",
  },

  cliStack: {
    display: "flex",
    flexDirection: "column",
    gap: "0.625rem",
    maxWidth: "35rem",
  },

  cliRow: {
    alignItems: "center",
    backgroundColor: clTokens.bgCode,
    borderColor: clTokens.borderStrong,
    borderRadius: radii.md,
    borderStyle: "solid",
    borderWidth: 1,
    display: "flex",
    minHeight: "2.75rem",
    overflow: "hidden",
  },

  cliCode: {
    color: clTokens.ink,
    flexGrow: 1,
    fontFamily: fonts.mono,
    fontSize: "0.8125rem",
    marginBlock: 0,
    overflowX: "auto",
    paddingBlock: "0.5rem",
    paddingInline: "0.875rem",
    whiteSpace: "nowrap",
  },

  cliDollar: {
    color: clTokens.brandDeep,
    marginRight: "0.5rem",
    userSelect: "none",
  },

  cliCopy: {
    alignItems: "center",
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
    display: "inline-flex",
    flexShrink: 0,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 500,
    gap: "0.375rem",
    height: "2.75rem",
    justifyContent: "center",
    minWidth: "4.75rem",
    paddingInline: "0.75rem",
    transitionDuration: "140ms",
    transitionProperty: "color, background-color",
  },

  heroActions: {
    alignItems: "center",
    display: "flex",
    flexWrap: "wrap",
    gap: "0.75rem",
    marginTop: "1.5rem",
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
    height: "2.625rem",
    paddingInline: "1.25rem",
  },

  btnNeutral: {
    backgroundColor: clTokens.bg,
    borderColor: clTokens.borderStrong,
    color: clTokens.ink,
    fontWeight: 550,
    height: "2.625rem",
    paddingInline: "1.125rem",
  },

  /* Rivet-style single-line hero p99 / verification metrics */
  heroStats: {
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    display: "flex",
    flexWrap: "wrap",
    gap: "0.75rem 1.5rem",
    listStyleType: "none",
    marginBottom: 0,
    marginTop: "2rem",
    paddingInline: 0,
    paddingTop: "1.25rem",
  },

  heroStatVal: {
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.9375rem",
    fontWeight: 700,
    fontVariantNumeric: "tabular-nums",
  },

  heroStatLbl: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
    marginLeft: "0.375rem",
  },

  /* Code + Mental Model 2-col split (workerd.dev inspired) */
  split50: {
    display: "grid",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "minmax(0, 1.05fr) minmax(0, 0.95fr)",
    },
  },

  codePaneCol: {
    backgroundColor: clTokens.bgCode,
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

  codeFileHead: {
    alignItems: "center",
    backgroundColor: clTokens.bgSubtle,
    borderBottomColor: clTokens.border,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
    color: clTokens.muted,
    display: "flex",
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 500,
    justifyContent: "space-between",
    paddingBlock: "0.5rem",
    paddingInline: "1.25rem",
  },

  codeFileHeadMid: {
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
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

  codeCopyBtn: {
    backgroundColor: "transparent",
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

  codeFoot: {
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    color: clTokens.soft,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    marginTop: "auto",
    paddingBlock: "0.75rem",
    paddingInline: "1.25rem",
  },

  proseCol: {
    borderTopColor: {
      default: clTokens.border,
      [LG]: "transparent",
    },
    borderTopStyle: "solid",
    borderTopWidth: {
      default: 1,
      [LG]: 0,
    },
    paddingBlock: {
      default: "2.5rem",
      [LG]: "3.5rem",
    },
    paddingInline: {
      default: "1.25rem",
      [MD]: "2.5rem",
      [LG]: "3.25rem",
    },
  },

  /* Headings & Prose */
  kicker: {
    color: clTokens.brandDeep,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    fontWeight: 600,
    letterSpacing: "0.06em",
    marginBottom: "0.625rem",
    marginTop: 0,
    textTransform: "uppercase",
  },

  h2: {
    color: clTokens.ink,
    fontSize: "clamp(1.625rem, 2.8vw, 2.25rem)",
    fontWeight: 650,
    letterSpacing: "-0.03em",
    lineHeight: 1.12,
    marginBottom: 0,
    marginTop: 0,
    textWrap: "balance",
  },

  h3: {
    color: clTokens.ink,
    fontSize: "1.0625rem",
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
    marginTop: "0.75rem",
    maxWidth: "56ch",
  },

  defList: {
    display: "flex",
    flexDirection: "column",
    gap: "0.875rem",
    listStyleType: "none",
    marginBottom: "1.75rem",
    marginTop: "1.5rem",
    paddingInline: 0,
  },

  defItem: {
    color: clTokens.muted,
    fontSize: "0.9375rem",
    lineHeight: 1.55,
  },

  defLead: {
    color: clTokens.ink,
    fontWeight: 650,
  },

  inlineCode: {
    backgroundColor: clTokens.bgSubtle,
    borderColor: clTokens.border,
    borderRadius: radii.xs,
    borderStyle: "solid",
    borderWidth: 1,
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.85em",
    paddingBlock: "0.08em",
    paddingInline: "0.32em",
  },

  link: {
    color: clTokens.brandDeep,
    fontWeight: 550,
    textDecoration: "underline",
    textDecorationThickness: "1px",
    textUnderlineOffset: "3px",
  },

  /* 3-Column Pattern Diagrams (workerd.dev inspired) */
  threeCol: {
    display: "grid",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "repeat(3, minmax(0, 1fr))",
    },
  },

  patternCell: {
    borderBottomColor: {
      default: clTokens.border,
      [LG]: "transparent",
    },
    borderBottomStyle: "solid",
    borderBottomWidth: {
      default: 1,
      [LG]: 0,
    },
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

  patternCellLast: {
    borderBottomWidth: 0,
    borderRightWidth: 0,
  },

  patternArt: {
    alignItems: "center",
    backgroundColor: clTokens.bgSubtle,
    borderBottomColor: clTokens.border,
    borderBottomStyle: "solid",
    borderBottomWidth: 1,
    display: "flex",
    height: "10.5rem",
    justifyContent: "center",
    paddingInline: "1.25rem",
  },

  patternBody: {
    paddingBlock: "1.5rem",
    paddingInline: "1.75rem",
  },

  patternDesc: {
    color: clTokens.muted,
    fontSize: "0.875rem",
    lineHeight: 1.58,
    marginBlock: 0,
  },

  /* Bindings 4x2 Grid (sproutboat.com inspired) */
  sectionHeaderRow: {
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

  bindingsGrid: {
    borderColor: clTokens.border,
    borderRadius: radii.lg,
    borderStyle: "solid",
    borderWidth: 1,
    display: "grid",
    gap: "1px",
    backgroundColor: clTokens.border,
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [SM]: "repeat(2, minmax(0, 1fr))",
      [LG]: "repeat(4, minmax(0, 1fr))",
    },
    overflow: "hidden",
  },

  bindingCard: {
    backgroundColor: {
      default: clTokens.bg,
      ":hover": {
        default: null,
        [FINE_HOVER]: clTokens.bgSubtle,
      },
    },
    color: clTokens.ink,
    display: "flex",
    flexDirection: "column",
    gap: "0.5rem",
    paddingBlock: "1.25rem",
    paddingInline: "1.25rem",
    textDecoration: "none",
    transitionDuration: "140ms",
    transitionProperty: "background-color",
  },

  bindingTop: {
    alignItems: "center",
    display: "flex",
    justifyContent: "space-between",
    gap: "0.5rem",
  },

  bindingName: {
    color: clTokens.ink,
    fontSize: "0.9375rem",
    fontWeight: 650,
    marginBlock: 0,
  },

  statusSupported: {
    backgroundColor: clTokens.okTint,
    borderColor: clTokens.okBorder,
    color: clTokens.ok,
    fontFamily: fonts.mono,
    fontSize: "0.6875rem",
    fontWeight: 600,
    paddingBlock: "0.0625rem",
    paddingInline: "0.4375rem",
  },

  bindingDesc: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.5,
    marginBlock: 0,
  },

  bindingApi: {
    backgroundColor: clTokens.bgSubtle,
    borderColor: clTokens.border,
    borderRadius: radii.sm,
    borderStyle: "solid",
    borderWidth: 1,
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    marginTop: "auto",
    overflow: "hidden",
    paddingBlock: "0.3125rem",
    paddingInline: "0.5rem",
    textOverflow: "ellipsis",
    whiteSpace: "nowrap",
  },

  compatStrip: {
    display: "flex",
    flexDirection: "column",
    gap: "0.5rem",
    marginTop: "1.25rem",
  },

  compatLine: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.6,
    marginBlock: 0,
  },

  compatStrong: {
    color: clTokens.ink,
    fontWeight: 600,
    marginRight: "0.375rem",
  },

  /* Tail Latency & Verification Section (sproutboat.com inspired, ZERO p50) */
  kpiGrid: {
    display: "grid",
    gap: "1rem",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [SM]: "repeat(2, minmax(0, 1fr))",
      [LG]: "repeat(4, minmax(0, 1fr))",
    },
    marginBottom: "1.75rem",
  },

  kpiCard: {
    backgroundColor: clTokens.bg,
    borderColor: clTokens.border,
    borderRadius: radii.lg,
    borderStyle: "solid",
    borderWidth: 1,
    paddingBlock: "1.25rem",
    paddingInline: "1.375rem",
  },

  kpiVal: {
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "clamp(1.5rem, 2.5vw, 2rem)",
    fontVariantNumeric: "tabular-nums",
    fontWeight: 700,
    letterSpacing: "-0.03em",
    lineHeight: 1.1,
    marginBottom: "0.375rem",
    marginTop: 0,
  },

  kpiLbl: {
    color: clTokens.ink,
    fontSize: "0.875rem",
    fontWeight: 600,
    marginBottom: "0.25rem",
    marginTop: 0,
  },

  kpiSub: {
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.5,
    marginBlock: 0,
  },

  barCard: {
    backgroundColor: clTokens.bgSubtle,
    borderColor: clTokens.border,
    borderRadius: radii.lg,
    borderStyle: "solid",
    borderWidth: 1,
    paddingBlock: "1.5rem",
    paddingInline: "1.5rem",
  },

  barCardHead: {
    alignItems: "baseline",
    display: "flex",
    flexWrap: "wrap",
    gap: "0.5rem 1rem",
    justifyContent: "space-between",
    marginBottom: "1.25rem",
  },

  barTitle: {
    color: clTokens.ink,
    fontSize: "0.9375rem",
    fontWeight: 650,
    marginBlock: 0,
  },

  barCaption: {
    color: clTokens.soft,
    fontFamily: fonts.mono,
    fontSize: "0.75rem",
    marginBlock: 0,
  },

  barRows: {
    display: "flex",
    flexDirection: "column",
    gap: "0.875rem",
  },

  barRow: {
    alignItems: "center",
    display: "grid",
    gap: "0.75rem 1rem",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [MD]: "15.5rem minmax(0, 1fr) 4.5rem",
    },
  },

  barName: {
    color: clTokens.ink,
    fontSize: "0.8125rem",
    fontWeight: 550,
  },

  barTrack: {
    backgroundColor: clTokens.barTrack,
    borderRadius: radii.xs,
    height: "0.625rem",
    overflow: "hidden",
    width: "100%",
  },

  barFillBrand: {
    backgroundColor: clTokens.brand,
    borderRadius: radii.xs,
    height: "100%",
    width: "4.5%",
  },

  barFillMuted: {
    backgroundColor: clTokens.soft,
    borderRadius: radii.xs,
    height: "100%",
    width: "100%",
  },

  barValue: {
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.8125rem",
    fontVariantNumeric: "tabular-nums",
    fontWeight: 650,
    textAlign: {
      default: "left",
      [MD]: "right",
    },
  },

  barNote: {
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
    color: clTokens.muted,
    fontSize: "0.8125rem",
    lineHeight: 1.55,
    marginBottom: 0,
    marginTop: "1.25rem",
    paddingTop: "1rem",
  },

  verifyGrid: {
    display: "grid",
    gap: "1rem",
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      [LG]: "repeat(3, minmax(0, 1fr))",
    },
    marginTop: "1.25rem",
  },

  verifyCard: {
    backgroundColor: clTokens.bg,
    borderColor: clTokens.border,
    borderRadius: radii.lg,
    borderStyle: "solid",
    borderWidth: 1,
    paddingBlock: "1.25rem",
    paddingInline: "1.375rem",
  },

  /* Fleet Architecture Split */
  fleetDiagramCol: {
    alignItems: "center",
    backgroundColor: clTokens.bgSubtle,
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
    justifyContent: "center",
    paddingBlock: "2.25rem",
    paddingInline: {
      default: "1.25rem",
      [MD]: "2rem",
    },
  },

  stepList: {
    display: "flex",
    flexDirection: "column",
    gap: "1rem",
    listStyleType: "none",
    marginBottom: "1.5rem",
    marginTop: "1.5rem",
    paddingInline: 0,
  },

  stepRow: {
    display: "flex",
    flexDirection: "column",
    gap: "0.375rem",
  },

  stepMeta: {
    color: clTokens.ink,
    fontSize: "0.875rem",
    fontWeight: 600,
    marginBlock: 0,
  },

  stepNumTag: {
    color: clTokens.brandDeep,
    fontFamily: fonts.mono,
    marginRight: "0.5rem",
  },

  stepCmd: {
    backgroundColor: clTokens.bgCode,
    borderColor: clTokens.border,
    borderRadius: radii.md,
    borderStyle: "solid",
    borderWidth: 1,
    color: clTokens.ink,
    fontFamily: fonts.mono,
    fontSize: "0.78125rem",
    lineHeight: 1.55,
    marginBlock: 0,
    overflowX: "auto",
    paddingBlock: "0.625rem",
    paddingInline: "0.875rem",
  },

  /* Collapsible <details> FAQ (sproutboat.com inspired) */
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
    fontSize: "1rem",
    fontWeight: 550,
    gap: "1rem",
    justifyContent: "space-between",
    paddingBlock: "1.125rem",
  },

  faqPlus: {
    color: clTokens.soft,
    flexShrink: 0,
    fontFamily: fonts.mono,
    fontSize: "1.25rem",
    fontWeight: 400,
    lineHeight: 1,
    transitionDuration: "180ms",
    transitionProperty: "transform",
    transitionTimingFunction: motion.easeOut,
  },

  faqAnswer: {
    color: clTokens.muted,
    fontSize: "0.9375rem",
    lineHeight: 1.62,
    marginBottom: 0,
    marginTop: 0,
    maxWidth: "68ch",
    paddingBottom: "1.25rem",
  },

  /* Closing Band (high-contrast, crisp in both light & dark) */
  closingBand: {
    backgroundColor: clTokens.bgInvert,
    color: clTokens.inkInvert,
    paddingBlock: {
      default: "3.25rem",
      [LG]: "4.25rem",
    },
    paddingInline: {
      default: "1.25rem",
      [MD]: "2.5rem",
      [LG]: "3.25rem",
    },
  },

  closingRow: {
    alignItems: {
      default: "flex-start",
      [LG]: "center",
    },
    display: "flex",
    flexDirection: {
      default: "column",
      [LG]: "row",
    },
    gap: "2rem",
    justifyContent: "space-between",
  },

  closingTitle: {
    color: clTokens.inkInvert,
    fontSize: "clamp(1.625rem, 3vw, 2.375rem)",
    fontWeight: 650,
    letterSpacing: "-0.03em",
    lineHeight: 1.1,
    marginBottom: "0.5rem",
    marginTop: 0,
    maxWidth: "24ch",
  },

  closingSub: {
    color: clTokens.mutedInvert,
    fontFamily: fonts.mono,
    fontSize: "0.8125rem",
    marginBlock: 0,
  },

  closingActions: {
    display: "flex",
    flexWrap: "wrap",
    gap: "0.75rem",
  },

  closingGhostBtn: {
    backgroundColor: "transparent",
    borderColor: "rgba(246, 246, 243, 0.34)",
    color: "#f6f6f3",
    fontWeight: 550,
    height: "2.625rem",
    paddingInline: "1.125rem",
  },

  /* Structured Footer */
  footer: {
    backgroundColor: clTokens.bg,
    borderTopColor: clTokens.border,
    borderTopStyle: "solid",
    borderTopWidth: 1,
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
    maxWidth: "75rem",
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
    maxWidth: "75rem",
    paddingBlock: "1.25rem",
    paddingInline: {
      default: "1.25rem",
      [MD]: "2rem",
    },
  },

  /* Syntax highlighting spans */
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
