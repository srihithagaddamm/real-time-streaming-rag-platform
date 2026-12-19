import { Search } from 'lucide-react'
import { cn } from '@/lib/utils'

export function Input({ className, ...props }) {
  return (
    <input
      className={cn(
        'h-10 w-full rounded-lg border border-[var(--border-color)] bg-[var(--bg-card)] px-3 text-sm text-[var(--text-primary)] placeholder:text-[var(--text-secondary)]/70 focus:border-[var(--sage)] focus:outline-none focus:ring-2 focus:ring-[var(--sage)]/25 disabled:opacity-50',
        className
      )}
      {...props}
    />
  )
}

export function SearchBar({ className, ...props }) {
  return (
    <div className={cn('relative', className)}>
      <Search className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-[var(--text-secondary)]" />
      <Input className="pl-9" {...props} />
    </div>
  )
}

export function Select({ className, children, ...props }) {
  return (
    <select
      className={cn(
        'h-10 w-full rounded-lg border border-[var(--border-color)] bg-[var(--bg-card)] px-3 text-sm text-[var(--text-primary)] focus:border-[var(--sage)] focus:outline-none focus:ring-2 focus:ring-[var(--sage)]/25 disabled:opacity-50',
        className
      )}
      {...props}
    >
      {children}
    </select>
  )
}
