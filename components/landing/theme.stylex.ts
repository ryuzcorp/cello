import * as stylex from "@stylexjs/stylex";
import { theme } from "coatx/themes.stylex";
import { colors, fonts, radii } from "coatx/tokens.stylex";
import { clTokens } from "./tokens.stylex";

const SANS =
  'var(--blume-ff-geist, ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif)';
const MONO =
  'var(--blume-ff-geist-mono, ui-monospace, "SF Mono", Menlo, Consolas, monospace)';

const lightCoatxOverrides = stylex.createTheme(colors, {
  accent: "#fdeae3",
  accentForeground: "#a82909",
  background: "#f6f2ea",
  border: "#e2d9c8",
  card: "#fffdf8",
  cardForeground: "#161412",
  chart1: "#f8491d",
  chart2: "#161412",
  chart3: "#2fa36b",
  chart4: "#766f66",
  chart5: "#e2d9c8",
  destructive: "#c2330e",
  destructiveForeground: "#ffffff",
  foreground: "#161412",
  info: "#2563eb",
  infoForeground: "#ffffff",
  input: "#e2d9c8",
  inputBackground: "#fffdf8",
  muted: "#ece5d8",
  mutedForeground: "#57514a",
  popover: "#fffdf8",
  popoverForeground: "#161412",
  primary: "#c2330e",
  primaryForeground: "#ffffff",
  ring: "#f8491d",
  secondary: "#161412",
  secondaryForeground: "#faf6ef",
  success: "#1e7a4c",
  successForeground: "#ffffff",
  warning: "#9a5b0c",
  warningForeground: "#ffffff",
});

const darkCoatxOverrides = stylex.createTheme(colors, {
  accent: "#321c15",
  accentForeground: "#ff8c66",
  background: "#141210",
  border: "#2d2722",
  card: "#1c1916",
  cardForeground: "#f4eee2",
  chart1: "#ff6a3d",
  chart2: "#f4eee2",
  chart3: "#7fd9a8",
  chart4: "#9e9588",
  chart5: "#2d2722",
  destructive: "#f87171",
  destructiveForeground: "#141210",
  foreground: "#f4eee2",
  info: "#8fb0ff",
  infoForeground: "#141210",
  input: "#2d2722",
  inputBackground: "#1c1916",
  muted: "#24201c",
  mutedForeground: "#b3a898",
  popover: "#1c1916",
  popoverForeground: "#f4eee2",
  primary: "#ff6a3d",
  primaryForeground: "#16120f",
  ring: "#ff6a3d",
  secondary: "#f4eee2",
  secondaryForeground: "#141210",
  success: "#7fd9a8",
  successForeground: "#141210",
  warning: "#e8c072",
  warningForeground: "#141210",
});

const darkClOverrides = stylex.createTheme(clTokens, {
  paper: "#141210",
  surface: "#1c1916",
  surfaceSubtle: "#221e1a",
  ink: "#f4eee2",
  muted: "#b3a898",
  soft: "#93887a",
  line: "#2d2722",
  brand: "#ff6a3d",
  brandDeep: "#ff7a52",
  brandTint: "#321c15",
  emberBg: "#1b0f0b",
  emberCard: "#261510",
  emberLine: "rgba(255, 224, 210, 0.14)",
  emberInk: "#faf4ec",
  emberMuted: "rgba(250, 244, 236, 0.78)",
  emberAccent: "#ff7a52",
  termBg: "#0e0d0c",
  termSurface: "#191614",
  termBorder: "#2d2722",
  termInk: "#f4eee2",
  termMuted: "#a89f93",
  termDim: "#70685e",
  ok: "#2fa36b",
  okInk: "#7fd9a8",
  danger: "#ff6a4d",
  dangerTint: "rgba(255, 106, 77, 0.16)",
  closingBg: "#0d0b0a",
  closingInk: "#f4eee2",
  closingMuted: "#b3a898",
  closingLine: "#29231f",
  closingAccent: "#ff7449",
  compareHighlight: "#261712",
  compareHighlightBorder: "#4e291d",
});

const celloFonts = stylex.createTheme(fonts, {
  sans: SANS,
  mono: MONO,
});

const celloRadii = stylex.createTheme(radii, {
  xs: "0.25rem",
  sm: "0.5rem",
  md: "0.625rem",
  lg: "0.875rem",
  xl: "1.125rem",
  full: "9999px",
});

export const lightThemeClasses = [
  theme("light"),
  stylex.props(lightCoatxOverrides, celloFonts, celloRadii).className ?? "",
]
  .filter(Boolean)
  .join(" ");

export const darkThemeClasses = [
  theme("dark"),
  stylex.props(darkCoatxOverrides, darkClOverrides, celloFonts, celloRadii).className ?? "",
]
  .filter(Boolean)
  .join(" ");
