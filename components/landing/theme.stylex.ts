import * as stylex from "@stylexjs/stylex";
import { theme } from "coatx/themes.stylex";
import { colors, fonts, radii } from "coatx/tokens.stylex";
import { clTokens } from "./tokens.stylex";

const SANS =
  '"Geist Variable", ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif';
const MONO =
  '"Geist Mono Variable", ui-monospace, "SF Mono", Menlo, Consolas, monospace';

const lightCoatx = stylex.createTheme(colors, {
  accent: "#f2f2ee",
  accentForeground: "#121210",
  background: "#fafaf8",
  border: "#e4e4de",
  card: "#ffffff",
  cardForeground: "#121210",
  chart1: "#f8491d",
  chart2: "#121210",
  chart3: "#15803d",
  chart4: "#73736c",
  chart5: "#e4e4de",
  destructive: "#c6330e",
  destructiveForeground: "#ffffff",
  foreground: "#121210",
  info: "#1d4ed8",
  infoForeground: "#ffffff",
  input: "#e4e4de",
  inputBackground: "#ffffff",
  muted: "#efefea",
  mutedForeground: "#54544e",
  popover: "#ffffff",
  popoverForeground: "#121210",
  primary: "#f8491d",
  primaryForeground: "#ffffff",
  ring: "#f8491d",
  secondary: "#121210",
  secondaryForeground: "#ffffff",
  success: "#15803d",
  successForeground: "#ffffff",
  warning: "#9a5b0c",
  warningForeground: "#ffffff",
});

const darkCoatx = stylex.createTheme(colors, {
  accent: "#1e1e21",
  accentForeground: "#f3f3f5",
  background: "#0b0b0c",
  border: "#252529",
  card: "#121214",
  cardForeground: "#f3f3f5",
  chart1: "#ff6438",
  chart2: "#f3f3f5",
  chart3: "#4ade80",
  chart4: "#8f8f96",
  chart5: "#252529",
  destructive: "#f87171",
  destructiveForeground: "#0b0b0c",
  foreground: "#f3f3f5",
  info: "#93c5fd",
  infoForeground: "#0b0b0c",
  input: "#252529",
  inputBackground: "#151518",
  muted: "#1a1a1d",
  mutedForeground: "#a1a1a8",
  popover: "#151518",
  popoverForeground: "#f3f3f5",
  primary: "#f8491d",
  primaryForeground: "#ffffff",
  ring: "#ff6438",
  secondary: "#f3f3f5",
  secondaryForeground: "#0b0b0c",
  success: "#4ade80",
  successForeground: "#0b0b0c",
  warning: "#fbbf24",
  warningForeground: "#0b0b0c",
});

const darkCl = stylex.createTheme(clTokens, {
  bg: "#0b0b0c",
  surface: "#121214",
  surfaceMuted: "#19191c",
  codeBg: "#151518",
  ink: "#f3f3f5",
  muted: "#a1a1a8",
  soft: "#7a7a82",
  border: "#252529",
  borderStrong: "#38383f",
  brand: "#ff6438",
  brandHover: "#f8491d",
  brandDeep: "#ff835c",
  brandTint: "#2a140e",
  brandBorder: "#5e2717",
  ok: "#4ade80",
  okTint: "#0e2618",
  okBorder: "#1f5133",
  synKey: "#93c5fd",
  synStr: "#86efac",
  synKw: "#fca5a5",
  synNum: "#fdba74",
  synComment: "#8b8b94",
});

const celloFonts = stylex.createTheme(fonts, {
  sans: SANS,
  mono: MONO,
});

const celloRadii = stylex.createTheme(radii, {
  xs: "0.25rem",
  sm: "0.375rem",
  md: "0.5rem",
  lg: "0.75rem",
  xl: "1rem",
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
