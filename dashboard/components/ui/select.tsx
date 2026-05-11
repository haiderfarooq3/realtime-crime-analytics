import { type SelectHTMLAttributes, forwardRef } from 'react'
import { clsx } from 'clsx'

interface SelectProps extends SelectHTMLAttributes<HTMLSelectElement> {
  label?: string
}

export const Select = forwardRef<HTMLSelectElement, SelectProps>(
  ({ label, className, children, ...props }, ref) => (
    <div className="flex flex-col gap-1">
      {label && (
        <span className="label-caps">{label}</span>
      )}
      <select
        ref={ref}
        className={clsx(
          'h-9 px-3 pr-8 rounded border border-graphite-600',
          'bg-graphite-800 text-graphite-200 text-sm',
          'focus:outline-none focus:border-teal-500',
          'appearance-none cursor-pointer',
          'transition-colors duration-100',
          className,
        )}
        style={{
          backgroundImage: `url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%238a939e' stroke-width='2'%3E%3Cpolyline points='6 9 12 15 18 9'%3E%3C/polyline%3E%3C/svg%3E")`,
          backgroundRepeat: 'no-repeat',
          backgroundPosition: 'right 10px center',
        }}
        {...props}
      >
        {children}
      </select>
    </div>
  ),
)
Select.displayName = 'Select'
