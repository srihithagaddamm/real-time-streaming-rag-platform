import { useState } from 'react'
import { ChevronDown, ChevronRight, HelpCircle } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { cn } from '@/lib/utils'

export function Tooltip({ text, children }) {
  return (
    <span className="group relative inline-flex items-center gap-1">
      {children}
      <HelpCircle
        className="h-3.5 w-3.5 text-[var(--text-secondary)] cursor-help"
        aria-label={text}
      />
      <span className="pointer-events-none absolute bottom-full left-1/2 z-30 mb-1.5 hidden w-56 -translate-x-1/2 rounded-lg border border-[var(--border-color)] bg-[var(--bg-card)] px-2.5 py-1.5 text-[11px] font-normal leading-snug text-[var(--text-primary)] group-hover:block">
        {text}
      </span>
    </span>
  )
}

export function ExpandablePanel({ title, subtitle, defaultOpen = false, children }) {
  const [open, setOpen] = useState(defaultOpen)
  return (
    <div className="rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)]">
      <button
        type="button"
        onClick={() => setOpen((prev) => !prev)}
        className="flex w-full items-center justify-between gap-3 px-4 py-3 text-left cursor-pointer"
      >
        <div className="min-w-0">
          <p className="truncate text-sm font-medium text-[var(--text-primary)]">{title}</p>
          {subtitle && (
            <p className="truncate text-xs text-[var(--text-secondary)]">{subtitle}</p>
          )}
        </div>
        {open ? (
          <ChevronDown className="h-4 w-4 shrink-0 text-[var(--text-secondary)]" />
        ) : (
          <ChevronRight className="h-4 w-4 shrink-0 text-[var(--text-secondary)]" />
        )}
      </button>
      {open && (
        <div className="border-t border-[var(--border-color)] px-4 py-3 text-xs text-[var(--text-primary)]">
          {children}
        </div>
      )}
    </div>
  )
}

export function ConfirmDialog({
  open,
  title,
  description,
  confirmLabel = 'Confirm',
  onConfirm,
  onCancel,
}) {
  if (!open) return null
  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/25 p-4"
      role="dialog"
      aria-modal="true"
    >
      <div className={cn('w-full max-w-md rounded-xl border border-[var(--border-color)] bg-[var(--bg-card)] p-6')}>
        <h3 className="text-base font-semibold text-[var(--text-primary)]">{title}</h3>
        <p className="mt-2 text-sm text-[var(--text-secondary)]">{description}</p>
        <div className="mt-5 flex justify-end gap-2">
          <Button variant="outline" size="sm" onClick={onCancel}>
            Cancel
          </Button>
          <Button variant="primary" size="sm" onClick={onConfirm}>
            {confirmLabel}
          </Button>
        </div>
      </div>
    </div>
  )
}

