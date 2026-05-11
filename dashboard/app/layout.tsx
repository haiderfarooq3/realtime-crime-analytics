import type { Metadata } from 'next'
import { DM_Mono, Instrument_Sans } from 'next/font/google'
import { AppShell } from '@/components/shell/app-shell'
import './globals.css'

const instrumentSans = Instrument_Sans({
  subsets:  ['latin'],
  weight:   ['400', '500', '600', '700'],
  variable: '--font-instrument',
  display:  'swap',
})

const dmMono = DM_Mono({
  subsets:  ['latin'],
  weight:   ['300', '400', '500'],
  variable: '--font-dm-mono',
  display:  'swap',
})

export const metadata: Metadata = {
  title: {
    default:  'CrimeWatch — Chicago Real-Time Analytics',
    template: '%s | CrimeWatch',
  },
  description:
    'Real-time crime analytics and intelligent alert system for Chicago PD datasets. ' +
    'Powered by Apache Spark, Storm, Kafka, and PostgreSQL.',
  keywords: ['crime analytics', 'chicago', 'real-time', 'big data', 'dashboard'],
}

export default function RootLayout({
  children,
}: {
  children: React.ReactNode
}) {
  return (
    <html
      lang="en"
      className={`${instrumentSans.variable} ${dmMono.variable} dark`}
      suppressHydrationWarning
    >
      <head>
        <meta name="color-scheme" content="dark" />
        <link rel="icon" href="/favicon.svg" type="image/svg+xml" />
      </head>
      <body className="bg-graphite-950 text-graphite-100 antialiased">
        <AppShell>{children}</AppShell>
      </body>
    </html>
  )
}
