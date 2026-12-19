import { cn } from '@/lib/utils'

const VARIANTS = {
  primary:
    'bg-[var(--sage)] text-white hover:bg-[var(--sage-hover)] border border-[var(--sage)]',
  secondary:
    'bg-[var(--bg-subtle)] text-[var(--text-primary)] hover:bg-[#E5E2D7] border border-[var(--border-color)]',
  outline:
    'bg-[var(--bg-card)] text-[var(--text-primary)] hover:bg-[var(--bg-page)] border border-[var(--border-color)]',
  ghost:
    'bg-transparent text-[var(--text-secondary)] hover:bg-[var(--bg-subtle)] hover:text-[var(--text-primary)] border border-transparent',
  danger:
    'bg-[var(--status-error)] text-white hover:opacity-90 border border-[var(--status-error)]',
}

const SIZES = {
  sm: 'h-8 px-3 text-xs',
  md: 'h-10 px-4 text-sm',
  lg: 'h-11 px-5 text-sm',
}

export function Button({
  children,
  variant = 'primary',
  size = 'md',
  className,
  ...props
}) {
  return (
    <button
      className={cn(
        'inline-flex items-center justify-center gap-2 rounded-lg font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--sage)]/40 disabled:pointer-events-none disabled:opacity-50 cursor-pointer',
        VARIANTS[variant],
        SIZES[size],
        className
      )}
      {...props}
    >
      {children}
    </button>
  )
}

export function IconButton({
  children,
  label,
  variant = 'outline',
  className,
  ...props
}) {
  return (
    <button
      aria-label={label}
      title={label}
      className={cn(
        'inline-flex h-9 w-9 items-center justify-center rounded-lg transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--sage)]/40 disabled:pointer-events-none disabled:opacity-50 cursor-pointer',
        VARIANTS[variant],
        className
      )}
      {...props}
    >
      {children}
    </button>
  )
}
