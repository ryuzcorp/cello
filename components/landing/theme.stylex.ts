import * as stylex from "@stylexjs/stylex";
import { theme } from "coatx/themes.stylex";
import { colors, fonts, radii } from "coatx/tokens.stylex";
import { clTokens } from "./tokens.stylex";

const SANS =
  '"Geist Variable", ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif';
const MONO =
  '"Geist Mono Variable", ui-monospace, "SF Mono", Menlo, Consolas, monospace';

const lightCoatx = stylex.createTheme(colors, {
  accent: "#f3f3f0",
  accentForeground: "#111110",
  background: "#ffffff",
  border: "#e2e2dc",
  card: "#ffffff",
  cardForeground: "#111110",
  chart1: "#f8491d",
  chart2: "#111110",
  chart3: "#15803d",
  chart4: "#73736c",
  chart5: "#e2e2dc",
  destructive: "#c6330e",
  destructiveForeground: "#ffffff",
  foreground: "#111110",
  info: "#1d4ed8",
  infoForeground: "#ffffff",
  input: "#e2e2dc",
  inputBackground: "#ffffff",
  muted: "#f3f3f0",
  mutedForeground: "#52524c",
  popover: "#ffffff",
  popoverForeground: "#111110",
  primary: "#f8491d",
  primaryForeground: "#ffffff",
  ring: "#f8491d",
  secondary: "#111110",
  secondaryForeground: "#ffffff",
  success: "#15803d",
  successForeground: "#ffffff",
  warning: "#9a5b0c",
  warningForeground: "#ffffff",
});

const darkCoatx = stylex.createTheme(colors, {
  accent: "#1e1e1c",
  accentForeground: "#f4f4f1",
  background: "#0c0c0b",
  border: "#262624",
  card: "#121210",
  cardForeground: "#f4f4f1",
  chart1: "#ff6438",
  chart2: "#f4f4f1",
  chart3: "#4ade80",
  chart4: "#8f8f88",
  chart5: "#262624",
  destructive: "#f87171",
  destructiveForeground: "#0c0c0b",
  foreground: "#f4f4f1",
  info: "#93c5fd",
  infoForeground: "#0c0c0b",
  input: "#262624",
  inputBackground: "#141412",
  muted: "#1a1a18",
  mutedForeground: "#a6a69f",
  popover: "#141412",
  popoverForeground: "#f4f4f1",
  primary: "#f8491d",
  primaryForeground: "#ffffff",
  ring: "#ff6438",
  secondary: "#f4f4f1",
  secondaryForeground: "#0c0c0b",
  success: "#4ade80",
  successForeground: "#0c0c0b",
  warning: "#fbbf24",
  warningForeground: "#0c0c0b",
});

const darkCl = stylex.createTheme(clTokens, {
  bg: "#0c0c0b",
  bgSubtle: "#121210",
  bgCode: "#11110f",
  bgInvert: "#161614",
  ink: "#f4f4f1",
  inkInvert: "#f4f4f1",
  muted: "#a6a69f",
  mutedInvert: "#a6a69f",
  soft: "#7c7c75",
  border: "#262624",
  borderStrong: "#3d3d38",
  borderInvert: "#2d2d29",
  brand: "#ff6438",
  brandHover: "#f8491d",
  brandDeep: "#ff835c",
  brandTint: "#2b140d",
  brandBorder: "#5e2717",
  ok: "#4ade80",
  okTint: "#0e2618",
  okBorder: "#1f5133",
  barTrack: "#22221f",
  synKey: "#93c5fd",
  synStr: "#86efac",
  synKw: "#fca5a5",
  synNum: "#fdba74",
  synComment: "#8b8b84",
});

const celloFonts = stylex.createTheme(fonts, {
  sans: SANS,
  mono: MONO,
});

const celloRadii = stylex.createTheme(radii, {
  xs: "0.25rem",
  sm: "0.375rem",
  md: "0.5rem",
  lg: "0.625rem",
  xl: "0.75rem",
  full: "9999px",
});

export const lightThemeClasses = [
  theme("light"),
  stylex.props(lightCoatx, celloFonts, celloRadii).className ?? "",
]
  .filter(Boolean)
  .join(" ");

export const darkThemeClasses = [
  theme("dark"),
  stylex.props(darkCoatx, darkCl, celloFonts, celloRadii).className ?? "",
]
  .filter(Boolean)
  .join(" ");
