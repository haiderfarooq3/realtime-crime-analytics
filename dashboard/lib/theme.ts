/**
 * Design tokens — single source of truth for JS-side usage.
 * Tailwind config mirrors these values.
 */

export const colors = {
  bg:          '#0d0f12',
  bgRaised:    '#141619',
  bgElevated:  '#1a1d21',
  border:      '#272c33',
  borderDim:   '#1e2126',

  text:        '#dde1e6',
  textMuted:   '#8a939e',
  textDim:     '#5a6370',

  oxblood:     '#8B1A1A',
  oxbloodDim:  '#5c0000',
  ember:       '#D97706',
  emberDim:    '#92400e',
  teal:        '#1a8c8c',
  tealDim:     '#0a4f4f',

  severity: {
    critical: '#a52020',
    high:     '#D97706',
    medium:   '#b45309',
    low:      '#1a8c8c',
  },
} as const

export const spacing = {
  1:  4,
  2:  8,
  3:  12,
  4:  16,
  6:  24,
  8:  32,
  12: 48,
  16: 64,
} as const

export const chartColors = {
  primary:   '#1a8c8c',
  secondary: '#D97706',
  tertiary:  '#8B1A1A',
  muted:     '#3a4149',
  grid:      '#1e2126',
  axis:      '#5a6370',
} as const
