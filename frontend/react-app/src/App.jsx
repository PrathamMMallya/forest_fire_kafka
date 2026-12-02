import React, {useEffect, useState, useCallback} from 'react'
import Sidebar from './components/Sidebar'
import DashboardOverview from './components/DashboardOverview'
import LiveFeed from './components/LiveFeed'
import DriftDashboard from './components/DriftDashboard'
import FeatureTrends from './components/FeatureTrends'
import Chat from './components/Chat'

import OverviewPage from './pages/OverviewPage'
import LivePredictionsPage from './pages/LivePredictionsPage'
import DriftPage from './pages/DriftPage'
import ModelComparisonPage from './pages/ModelComparisonPage'
import RetrainPage from './pages/RetrainPage'

const PAGE_TITLES = {
  map: 'ISRO MOSDAC 3D Fire Map',
  overview: 'Dashboard Overview',
  live: 'Live Predictions',
  drift: 'Drift Monitoring',
  model: 'Model Comparison',
  retrain: 'Model Retrain',
  chat: 'Chat'
}

// The restored 3D India wildfire map (served from public/map.html).
// Its data calls go to /stream/* -> streaming monitoring API on :9992.
function MapPage() {
  return (
    <iframe
      title="ISRO MOSDAC 3D Fire Map"
      src="/map.html"
      style={{
        display: 'block',
        width: '100%',
        height: 'calc(100vh - 150px)',
        minHeight: 720,
        border: '1px solid rgba(255,255,255,0.06)',
        borderRadius: 12,
        background: '#0b111e'
      }}
    />
  )
}

function App(){
  const [apiUrl,setApiUrl] = useState(import.meta.env.VITE_API_URL ?? '/api')
  const agentUrl = import.meta.env.VITE_AGENT_URL ?? '/agent'
  const [health, setHealth] = useState('unknown')
  const [modelInfo, setModelInfo] = useState(null)
  const [showChat, setShowChat] = useState(false)

  const checkHealth = useCallback(async ()=>{
    try{
      const r = await fetch(`${apiUrl}/`)
      const j = await r.json()
      setHealth(j.status || 'ok')
    }catch(e){
      setHealth('unreachable')
    }
  },[apiUrl])

  useEffect(()=>{checkHealth()},[checkHealth])

  useEffect(()=>{
    let cancelled=false
    async function loadModel(){
      try{
        const r = await fetch(`${apiUrl}/model`)
        if(!r.ok) return
        const j = await r.json()
        if(!cancelled) setModelInfo(j)
      }catch(e){}
    }
    loadModel()
    return ()=>{cancelled=true}
  },[apiUrl])

  const [page, setPage] = useState('map')

  function renderPage(){
    switch(page){
      case 'map': return <MapPage />
      case 'overview': return <OverviewPage apiUrl={apiUrl} />
      case 'live': return <LivePredictionsPage apiUrl={apiUrl} />
      case 'drift': return <DriftPage apiUrl={apiUrl} />
      case 'model': return <ModelComparisonPage apiUrl={apiUrl} />
      case 'retrain': return <RetrainPage apiUrl={apiUrl} />
      case 'chat': return <Chat apiUrl={agentUrl} onClose={()=>setPage('map')} />
      default: return <MapPage />
    }
  }

  return (
    <div className={'container' + (page === 'map' ? ' wide' : '')}>
      <Sidebar selected={page} onNavigate={setPage} />
      <main className="main">
        <div className="header">
          <div>
            <h2>{PAGE_TITLES[page] || 'Dashboard'}</h2>
            <div className="small">Real-time monitoring of your wildfire prediction system</div>
          </div>

          <div style={{textAlign:'right'}}>
            <div className="small">API URL</div>
            <input value={apiUrl} onChange={(e)=>setApiUrl(e.target.value)} style={{padding:'6px',borderRadius:8,marginRight:8}} />
            <button className="button" onClick={checkHealth}>Check</button>
            <div className="small" style={{marginTop:6}}>Status: <span className="badge">{health}</span></div>
            <div className="small" style={{marginTop:6}}>Model: <span className="badge">{modelInfo?.model_name ?? '—'}</span></div>
          </div>
        </div>

        <div className={'card' + (page === 'map' ? ' map-card' : '')}>
          {renderPage()}
        </div>

        <div className="footer">⚠️ Note: If the frontend runs in Docker, use the `/api` proxy (configured in nginx) to reach the inference service, `/agent` for the multi-agent system, or `/stream` for the streaming monitoring API.</div>
      </main>

      {/* Side chat handle — opens the agent chat panel */}
      {!showChat && (
        <button
          className="chat-side-button"
          onClick={() => setShowChat(true)}
          title="Open Fire Intelligence chat"
        >
          💬 Chat
        </button>
      )}

      {showChat && (
        <div className="chat-panel">
          <Chat
            apiUrl={agentUrl}
            onClose={() => setShowChat(false)}
          />
        </div>
      )}
    </div>
  )
}

export default App
