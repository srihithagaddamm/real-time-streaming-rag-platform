import {
  AlertTriangle,
  CheckCircle2,
  Info,
  XCircle,
} from 'lucide-react'
import { cn } from '@/lib/utils'

const TONES = {
  success:
    'bg-[var(--status-success-light)] text-[var(--status-success)] border-[#C9D8C5]',
  warning:
    'bg-[var(--status-warning-light)] text-[var(--status-warning)] border-[#E7C9BE]',
  error:
    'bg-[var(--status-error-light)] text-[var(--status-error)] border-[#E7C2BD]',
  info:
    'bg-[var(--status-info-light)] text-[var(--status-info)] border-[#C8D4DC]',
  neutral:
    'bg-[var(--bg-subtle)] text-[var(--text-secondary)] border-[var(--border-color)]',
}

const ICONS = {
  success: CheckCircle2,
  warning: AlertTriangle,
  error: XCircle,
  info: Info,
  neutral: null,
}

export function StatusBadge({
  children,
  tone = 'neutral',
  showIcon = true,
  className,
}) {
  const Icon = showIcon ? ICONS[tone] : null
  return (
    <span
      className={cn(
        'inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium whitespace-nowrap',
        TONES[tone] || TONES.neutral,
        className
      )}
    >
      {Icon && <Icon className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />}
      {children}
    </span>
  )
}

export { StatusBadge as Badge }
