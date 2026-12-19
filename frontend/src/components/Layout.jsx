import { useState } from 'react'
import {
  Activity,
  BarChart3,
  Compass,
  FolderKanban,
  LayoutDashboard,
  Menu,
  MessageSquareText,
  Settings,
  X,
} from 'lucide-react'
import { StatusBadge } from '@/components/ui/badge'
import { cn } from '@/lib/utils'

const PRIMARY_NAV = [
  { id: 'overview', label: 'Overview', icon: LayoutDashboard },
  { id: 'workspace', label: 'Data Workspace', icon: FolderKanban },
  { id: 'assistant', label: 'AI Assistant', icon: MessageSquareText },
  { id: 'activity', label: 'Live Activity', icon: Activity },
  { id: 'insights', label: 'Data Insights', icon: BarChart3 },
  { id: 'explorer', label: 'System Explorer', icon: Compass },
]

const SETTINGS_NAV = { id: 'settings', label: 'Settings', icon: Settings }

export function Layout({ activePage, onNavigate, backendHealth, children }) {
  const [mobileOpen, setMobileOpen] = useState(false)

  const allItems = [...PRIMARY_NAV, SETTINGS_NAV]
  const currentLabel =
    allItems.find((item) => item.id === activePage)?.label || 'Overview'

  function handleSelect(id) {
    onNavigate(id)
    setMobileOpen(false)
  }

  function renderNavButton(item) {
    const Icon = item.icon
    const isActive = activePage === item.id
    return (
      <button
        key={item.id}
        onClick={() => handleSelect(item.id)}
        aria-current={isActive ? 'page' : undefined}
        className={cn(
          'flex w-full items-center gap-3 rounded-lg px-3.5 py-2.5 text-sm font-medium transition-colors cursor-pointer',
          isActive
            ? 'bg-[var(--sage)] text-white'
            : 'text-[var(--text-secondary)] hover:bg-[var(--bg-subtle)] hover:text-[var(--text-primary)]'
        )}
      >
        <Icon className="h-4 w-4 shrink-0" />
        <span>{item.label}</span>
      </button>
    )
  }

  return (
    <div className="min-h-screen bg-[var(--bg-page)] text-[var(--text-primary)] lg:flex">
      {/* Sidebar */}
      <aside
        className={cn(
          'border-r border-[var(--border-color)] bg-[var(--bg-card)] lg:flex lg:w-64 lg:shrink-0 lg:flex-col lg:justify-between',
          mobileOpen ? 'block border-b' : 'hidden lg:flex'
        )}
      >
        <div className="p-5">
          <div className="mb-7 hidden lg:block">
            <p className="text-[11px] font-semibold uppercase tracking-[0.16em] text-[var(--sage)]">
              Streaming RAG
            </p>
            <span className="mt-1 block font-serif text-2xl text-[var(--text-primary)]">
              Archivum
            </span>
          </div>

          <nav className="space-y-1" aria-label="Primary navigation">
            {PRIMARY_NAV.map(renderNavButton)}
          </nav>
        </div>

        <div className="border-t border-[var(--border-color)] p-5">
          {renderNavButton(SETTINGS_NAV)}
        </div>
      </aside>

      {/* Main Column */}
      <div className="flex min-w-0 flex-1 flex-col">
        {/* Consistent Top Header */}
        <header className="sticky top-0 z-20 flex h-14 items-center justify-between border-b border-[var(--border-color)] bg-[var(--bg-card)] px-4 sm:px-8 lg:px-10">
          <div className="flex items-center gap-3">
            <button
              onClick={() => setMobileOpen((prev) => !prev)}
              className="rounded-lg border border-[var(--border-color)] p-1.5 text-[var(--text-primary)] lg:hidden cursor-pointer"
              aria-label="Toggle navigation"
            >
              {mobileOpen ? <X className="h-4 w-4" /> : <Menu className="h-4 w-4" />}
            </button>
            <span className="text-sm font-medium text-[var(--text-primary)]">
              {currentLabel}
            </span>
          </div>

          <div className="flex items-center gap-2">
            {backendHealth === null ? (
              <StatusBadge tone="neutral">Checking API…</StatusBadge>
            ) : backendHealth.status === 'ok' ? (
              <StatusBadge tone="success">API Online</StatusBadge>
            ) : (
              <StatusBadge tone="error">API Offline</StatusBadge>
            )}
          </div>
        </header>

        {/* Main Content Area */}
        <main className="flex-1 px-4 py-7 sm:px-8 lg:px-10">
          <div className="mx-auto max-w-5xl">{children}</div>
        </main>
      </div>
    </div>
  )
}
