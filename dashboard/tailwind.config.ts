import type { Config } from 'tailwindcss'

const config: Config = {
  content: [
    './pages/**/*.{js,ts,jsx,tsx,mdx}',
    './components/**/*.{js,ts,jsx,tsx,mdx}',
    './app/**/*.{js,ts,jsx,tsx,mdx}',
    './lib/**/*.{js,ts,jsx,tsx}',
    './hooks/**/*.{js,ts,jsx,tsx}',
  ],
  darkMode: 'class',
  theme: {
    extend: {
      colors: {
        // Core palette — Industrial Graphite
        graphite: {
          950: '#080a0d',
          900: '#0d0f12',
          800: '#141619',
          750: '#1a1d21',
          700: '#1e2126',
          600: '#272c33',
          500: '#3a4149',
          400: '#5a6370',
          300: '#8a939e',
          200: '#b8bec5',
          100: '#dde1e6',
          50:  '#f0f2f4',
        },
        // Severity accents
        oxblood: {
          900: '#3d0000',
          800: '#5c0000',
          700: '#7a0000',
          600: '#8B1A1A',
          500: '#a52020',
          400: '#c43030',
          300: '#e05050',
        },
        ember: {
          900: '#451a00',
          700: '#7c3300',
          600: '#92400e',
          500: '#b45309',
          400: '#D97706',
          300: '#f59e0b',
          200: '#fbbf24',
        },
        teal: {
          900: '#022c2c',
          700: '#0a4f4f',
          600: '#0d6b6b',
          500: '#0f8080',
          400: '#1a8c8c',
          300: '#2ba0a0',
          200: '#4db8b8',
          100: '#80d4d4',
        },
        // Severity semantic aliases
        severity: {
          critical: '#8B1A1A',
          high:     '#D97706',
          medium:   '#b45309',
          low:      '#1a8c8c',
        },
      },
      fontFamily: {
        sans: ['var(--font-instrument)', 'system-ui', 'sans-serif'],
        mono: ['var(--font-dm-mono)', 'Menlo', 'monospace'],
        display: ['var(--font-instrument)', 'system-ui', 'sans-serif'],
      },
      fontSize: {
        '2xs': ['0.65rem', { lineHeight: '1rem' }],
        xs:  ['0.75rem', { lineHeight: '1.125rem' }],
        sm:  ['0.8125rem', { lineHeight: '1.25rem' }],
        base:['0.9375rem', { lineHeight: '1.5rem' }],
        lg:  ['1.0625rem', { lineHeight: '1.625rem' }],
        xl:  ['1.1875rem', { lineHeight: '1.75rem' }],
        '2xl':['1.375rem', { lineHeight: '1.875rem' }],
        '3xl':['1.75rem',  { lineHeight: '2.25rem' }],
        '4xl':['2.25rem',  { lineHeight: '2.75rem' }],
        '5xl':['3rem',     { lineHeight: '3.5rem' }],
      },
      spacing: {
        '1':  '4px',
        '2':  '8px',
        '3':  '12px',
        '4':  '16px',
        '5':  '20px',
        '6':  '24px',
        '7':  '28px',
        '8':  '32px',
        '10': '40px',
        '12': '48px',
        '14': '56px',
        '16': '64px',
        '20': '80px',
        '24': '96px',
      },
      borderRadius: {
        sm:  '3px',
        DEFAULT: '4px',
        md:  '6px',
        lg:  '8px',
        xl:  '12px',
      },
      boxShadow: {
        'card': '0 1px 3px rgba(0,0,0,0.4), 0 1px 2px rgba(0,0,0,0.3)',
        'card-hover': '0 4px 12px rgba(0,0,0,0.5), 0 2px 4px rgba(0,0,0,0.3)',
        'panel': '0 8px 24px rgba(0,0,0,0.6)',
        'glow-oxblood': '0 0 12px rgba(139,26,26,0.4)',
        'glow-teal':    '0 0 12px rgba(26,140,140,0.3)',
      },
      animation: {
        'fade-up':    'fadeUp 0.18s ease-out forwards',
        'fade-in':    'fadeIn 0.15s ease-out forwards',
        'pulse-dot':  'pulseDot 2s ease-in-out infinite',
        'slide-in':   'slideIn 0.2s ease-out forwards',
      },
      keyframes: {
        fadeUp: {
          '0%':   { opacity: '0', transform: 'translateY(6px)' },
          '100%': { opacity: '1', transform: 'translateY(0)' },
        },
        fadeIn: {
          '0%':   { opacity: '0' },
          '100%': { opacity: '1' },
        },
        pulseDot: {
          '0%, 100%': { opacity: '1', transform: 'scale(1)' },
          '50%':      { opacity: '0.4', transform: 'scale(0.85)' },
        },
        slideIn: {
          '0%':   { opacity: '0', transform: 'translateX(-8px)' },
          '100%': { opacity: '1', transform: 'translateX(0)' },
        },
      },
    },
  },
  plugins: [],
}

export default config
