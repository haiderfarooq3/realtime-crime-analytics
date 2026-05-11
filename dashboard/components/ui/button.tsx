import { type ButtonHTMLAttributes, forwardRef } from 'react'
import { clsx } from 'clsx'

type ButtonVariant = 'default' | 'ghost' | 'outline' | 'danger'
type ButtonSize    = 'sm' | 'md' | 'lg'

interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: ButtonVariant
  size?:    ButtonSize
}

const variantMap: Record<ButtonVariant, string> = {
  default: 'bg-teal-700 hover:bg-teal-600 text-white border-transparent',
  ghost:   'bg-transparent hover:bg-graphite-700 text-graphite-200 border-transparent',
  outline: 'bg-transparent hover:bg-graphite-750 text-graphite-200 border-graphite-600',
  danger:  'bg-oxblood-700 hover:bg-oxblood-600 text-white border-transparent',
}

const sizeMap: Record<ButtonSize, string> = {
  sm: 'text-xs px-3 py-1.5 h-7',
  md: 'text-sm px-4 py-2 h-9',
  lg: 'text-base px-5 py-2.5 h-11',
}

export const Button = forwardRef<HTMLButtonElement, ButtonProps>(
  ({ variant = 'default', size = 'md', className, ...props }, ref) => (
    <button
      ref={ref}
      className={clsx(
        'inline-flex items-center justify-center gap-2 rounded border',
        'font-medium transition-colors duration-100 cursor-pointer',
        'disabled:opacity-40 disabled:cursor-not-allowed',
        variantMap[variant],
        sizeMap[size],
        className,
      )}
      {...props}
    />
  ),
)
Button.displayName = 'Button'
