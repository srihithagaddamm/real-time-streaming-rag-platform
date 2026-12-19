import { useEffect, useState } from 'react'
import { Layout } from '@/components/Layout'
import { fetchHealth } from '@/lib/api'
import { AssistantPage } from '@/pages/AssistantPage'
import { DataInsightsPage } from '@/pages/DataInsightsPage'
import { DataWorkspacePage } from '@/pages/DataWorkspacePage'
import { LiveActivityPage } from '@/pages/LiveActivityPage'
import { OverviewPage } from '@/pages/OverviewPage'
import { SettingsPage } from '@/pages/SettingsPage'
import { SystemExplorerPage } from '@/pages/SystemExplorerPage'

export default function App() {
  const [activePage, setActivePage] = useState('overview')
  const [backendHealth, setBackendHealth] = useState(null)

  function refreshHealth() {
    fetchHealth()
      .then((data) => setBackendHealth(data))
      .catch(() => setBackendHealth({ status: 'offline' }))
  }

  useEffect(() => {
    refreshHealth()
  }, [])

  function renderPage() {
    switch (activePage) {
      case 'workspace':
        return <DataWorkspacePage />
      case 'assistant':
        return <AssistantPage />
      case 'activity':
        return <LiveActivityPage />
      case 'insights':
        return <DataInsightsPage />
      case 'explorer':
        return <SystemExplorerPage />
      case 'settings':
        return <SettingsPage onRefreshHealth={refreshHealth} />
      case 'overview':
      default:
        return (
          <OverviewPage
            onNavigate={setActivePage}
            onHealthChange={setBackendHealth}
          />
        )
    }
  }

  return (
    <Layout
      activePage={activePage}
      onNavigate={setActivePage}
      backendHealth={backendHealth}
    >
      {renderPage()}
    </Layout>
  )
}
