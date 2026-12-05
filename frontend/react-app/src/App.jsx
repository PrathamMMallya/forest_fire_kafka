import React from 'react'
import Chat from './components/Chat'

const dashboardFrameStyle = {
  display: 'block',
  width: '100%',
  height: '100%',
  minHeight: 0,
  border: 0,
  background: '#0b111e'
}

function App() {
  return (
    <main className="dashboard-shell">
      <section className="dashboard-view" aria-label="Wildfire dashboard">
        <iframe
          title="ISRO MOSDAC wildfire monitor"
          src="/dashboard"
          style={dashboardFrameStyle}
        />
      </section>
      <aside className="chat-view" aria-label="Fire intelligence chatbot">
        <Chat />
      </aside>
    </main>
  )
}

export default App
