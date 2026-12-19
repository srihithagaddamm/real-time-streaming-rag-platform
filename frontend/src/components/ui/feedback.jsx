import { AlertCircle, CheckCircle2, Inbox, Info } from 'lucide-react'
import { cn } from '@/lib/utils'

export function EmptyState({ title, description, action, icon: Icon = Inbox }) {
  return (
    <div className="rounded-xl border border-dashed border-[var(--border-color)] bg-[var(--bg-page)] px-6 py-10 text-center">
      <Icon className="mx-auto h-6 w-6 text-[var(--text-secondary)]" />
      <p className="mt-3 text-sm font-medium text-[var(--text-primary)]">{title}</p>
      {description && (
        <p className="mx-auto mt-1 max-w-md text-xs text-[var(--text-secondary)]">
          {description}
        </p>
      )}
      {action && <div className="mt-4 flex justify-center">{action}</div>}
    </div>
  )
}

export function LoadingSkeleton({ rows = 3, className }) {
  return (
    <div className={cn('space-y-3', className)} aria-busy="true">
      {Array.from({ length: rows }).map((_, i) => (
        <div
          key={i}
          className="h-10 w-full animate-pulse rounded-lg bg-[var(--bg-subtle)]"
        />
      ))}
    </div>
  )
}

export function ErrorBanner({ message, className }) {
  if (!message) return null
  return (
    <div
      role="alert"
      className={cn(
        'flex items-start gap-2.5 rounded-lg border border-[#E7C2BD] bg-[var(--status-error-light)] px-4 py-3 text-sm text-[var(--status-error)]',
        className
      )}
    >
      <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
      <span>{message}</span>
    </div>
  )
}

export function NotificationBanner({
  tone = 'success',
  message,
  onDismiss,
  className,
}) {
  if (!message) return null
  const styles =
    tone === 'success'
      ? 'border-[#C9D8C5] bg-[var(--status-success-light)] text-[var(--status-success)]'
      : tone === 'warning'
      ? 'border-[#E7C9BE] bg-[var(--status-warning-light)] text-[var(--status-warning)]'
      : 'border-[#C8D4DC] bg-[var(--status-info-light)] text-[var(--status-info)]'

  const Icon = tone === 'success' ? CheckCircle2 : Info

  return (
    <div
      role="status"
      className={cn(
        'flex items-center justify-between gap-3 rounded-lg border px-4 py-3 text-sm',
        styles,
        className
      )}
    >
      <div className="flex items-center gap-2">
        <Icon className="h-4 w-4 shrink-0" />
        <span className="text-[var(--text-primary)]">{message}</span>
      </div>
      {onDismiss && (
        <button
          onClick={onDismiss}
          className="text-xs font-medium underline hover:opacity-80 cursor-pointer"
        >
          Dismiss
        </button>
      )}
    </div>
  )
}

