import { useState } from 'react'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { NotificationBanner } from '@/components/ui/feedback'
import { PageHeader } from '@/components/ui/headers'
import { Input } from '@/components/ui/input'
import { ConfirmDialog } from '@/components/ui/overlay'
import {
  DEFAULT_API_BASE_URL,
  getApiBaseUrl,
  resetApiBaseUrl,
  setApiBaseUrl,
} from '@/lib/api'

export function SettingsPage({ onRefreshHealth }) {
  const [apiUrl, setApiUrl] = useState(getApiBaseUrl())
  const [notice, setNotice] = useState('')
  const [confirmOpen, setConfirmOpen] = useState(false)

  function handleSave(e) {
    e.preventDefault()
    const saved = setApiBaseUrl(apiUrl)
    setApiUrl(saved)
    setNotice(`Backend URL updated to ${saved}.`)
    onRefreshHealth?.()
  }

  function handleConfirmReset() {
    const resetVal = resetApiBaseUrl()
    setApiUrl(resetVal)
    setConfirmOpen(false)
    setNotice(`Backend URL reset to default (${resetVal}).`)
    onRefreshHealth?.()
  }

  return (
    <div className="space-y-7">
      <PageHeader
        eyebrow="Workspace Configuration"
        title="Settings"
        description="Configure the FastAPI endpoint used by this frontend. Sensitive keys remain on the backend."
      />

      <Card>
        <CardHeader>
          <CardTitle>Backend Connection</CardTitle>
          <CardDescription>
            Default URL: <code>{DEFAULT_API_BASE_URL}</code>
          </CardDescription>
        </CardHeader>
        <CardContent>
          <form onSubmit={handleSave} className="space-y-4">
            <div className="max-w-md">
              <label className="mb-1.5 block text-xs font-medium text-[var(--text-secondary)]">
                FastAPI Base URL
              </label>
              <Input
                type="url"
                value={apiUrl}
                onChange={(e) => setApiUrl(e.target.value)}
                placeholder="http://localhost:8000"
              />
            </div>

            <div className="flex flex-wrap gap-2">
              <Button type="submit">Save Connection</Button>
              <Button
                type="button"
                variant="outline"
                onClick={() => setConfirmOpen(true)}
              >
                Reset to Default
              </Button>
            </div>

            <NotificationBanner
              tone="info"
              message={notice}
              onDismiss={() => setNotice('')}
            />
          </form>
        </CardContent>
      </Card>

      <ConfirmDialog
        open={confirmOpen}
        title="Reset Backend URL?"
        description={`This will restore the FastAPI base URL to ${DEFAULT_API_BASE_URL}.`}
        confirmLabel="Reset URL"
        onConfirm={handleConfirmReset}
        onCancel={() => setConfirmOpen(false)}
      />
    </div>
  )
}

