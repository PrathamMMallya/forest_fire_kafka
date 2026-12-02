
import React from 'react'

function Sidebar({
  selected = 'overview',
  onNavigate = () => {}
}) {
  const items = [
    { key: 'map', label: '3D Fire Map' },
    { key: 'overview', label: 'Overview' },
    { key: 'live', label: 'Live Predictions' },
    { key: 'drift', label: 'Drift Monitoring' },
    { key: 'model', label: 'Model Comparison' },
    { key: 'retrain', label: 'Retrain Model' },
    { key: 'chat', label: 'Chat Assistant' }
  ]

  return (
    <aside className="sidebar card">
      <div className="brand">
        <div className="logo">🔥</div>
        <div className="title">Wildfire Watch</div>
      </div>

      <nav className="nav">
        {items.map(it => (
          <div
            key={it.key}
            className={
              'nav-item' +
              (selected === it.key ? ' active' : '')
            }
            onClick={() => onNavigate(it.key)}
            style={{ cursor: 'pointer' }}
          >
            {it.label}
          </div>
        ))}
      </nav>

      <div className="sidebar-footer small">
        System Status
        <br />
        <span style={{ color: '#34d399' }}>
          ● All systems operational
        </span>
      </div>
    </aside>
  )
}

export default Sidebar
