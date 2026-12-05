
import React, {
  useEffect,
  useState,
  useRef,
  useCallback
} from 'react'

// Default agent-loop base URL.
// - dev: Vite proxies `/agent` -> http://localhost:6942 (see vite.config.js)
// - override with VITE_AGENT_URL for other deployments
const DEFAULT_AGENT_URL = import.meta.env.VITE_AGENT_URL || '/agent'
const CONVERSATION_STORAGE_KEY = 'fire-intelligence-conversation-id'

function getConversationId() {
  try {
    const existing = window.sessionStorage.getItem(CONVERSATION_STORAGE_KEY)
    if (existing) return existing
    const created = `chat_${Date.now()}_${Math.random().toString(36).slice(2, 9)}`
    window.sessionStorage.setItem(CONVERSATION_STORAGE_KEY, created)
    return created
  } catch {
    return `chat_${Date.now()}_${Math.random().toString(36).slice(2, 9)}`
  }
}

function Chat({
  apiUrl = DEFAULT_AGENT_URL,
  onClose
}) {
  const agentBase = String(apiUrl || DEFAULT_AGENT_URL).replace(/\/$/, '')

  const [messages, setMessages] = useState([])
  const [input, setInput] = useState('')
  const [loading, setLoading] = useState(false)
  const [connectionStatus, setConnectionStatus] = useState('Connecting...')

  const [conversationId] = useState(
    getConversationId
  )

  const abortRef = useRef(null)
  const messagesEndRef = useRef(null)

  // Scroll to the latest message
  useEffect(() => {
    messagesEndRef.current?.scrollIntoView({
      behavior: 'smooth'
    })
  }, [messages])

  // Generate unique message IDs
  const createId = () =>
    `${Date.now()}_${Math.random().toString(36).slice(2, 9)}`

  // Add a message
  const addMessage = useCallback((message) => {
    setMessages(prev => [
      ...prev,
      {
        id: createId(),
        ...message
      }
    ])
  }, [])

  // Abort any in-flight request
  const abortRequest = useCallback(() => {
    if (abortRef.current) {
      abortRef.current.abort()
      abortRef.current = null
    }
  }, [])

  // Load conversation history (agent loop stores {query} / {response} entries)
  useEffect(() => {
    let cancelled = false

    async function loadHistory() {
      try {
        const res = await fetch(
          `${agentBase}/conversation/${conversationId}/history`
        )

        if (!res.ok) return

        const payload = await res.json()

        if (cancelled) return

        const loadedMessages = (payload.history || []).map(h => ({
          type: h.type === 'user' ? 'user' : 'agent',
          text:
            h.type === 'user'
              ? h.query || ''
              : typeof h.response === 'string'
                ? h.response
                : h.response?.final_response ||
                  JSON.stringify(h.response, null, 2) || '',
          id: `${h.timestamp || Date.now()}_${Math.random().toString(36).slice(2, 9)}`
        }))

        setMessages(loadedMessages)
        setConnectionStatus('Connected')
      } catch (err) {
        console.warn('Could not load conversation history:', err)
      }
    }

    loadHistory()

    return () => {
      cancelled = true
    }
  }, [agentBase, conversationId])

  // Send a message (JSON POST — the agent loop has no SSE endpoint)
  const sendMessage = useCallback(async (e) => {
    e.preventDefault()

    const trimmed = input.trim()

    if (!trimmed || loading) return

    abortRequest()

    setInput('')
    setLoading(true)
    setConnectionStatus('Thinking...')

    // Display user message immediately
    addMessage({
      type: 'user',
      text: trimmed
    })

    const controller = new AbortController()
    abortRef.current = controller
    const conversation = messages
      .filter(msg => (msg.type === 'user' || msg.type === 'agent') && typeof msg.text === 'string')
      .map(msg => ({
        role: msg.type === 'agent' ? 'assistant' : 'user',
        content: msg.text
      }))
    conversation.push({ role: 'user', content: trimmed })

    try {
      const res = await fetch(`${agentBase}/query`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          query: trimmed,
          conversation_id: conversationId,
          conversation
        }),
        signal: controller.signal
      })

      const payload = await res.json().catch(() => null)

      if (!res.ok) {
        throw new Error(
          payload?.message || payload?.error || `Request failed (${res.status})`
        )
      }

      // final_response is a plain string (agent-loop API contract)
      const finalText =
        typeof payload?.final_response === 'string'
          ? payload.final_response
          : payload?.final_response?.response_text ||
            JSON.stringify(payload, null, 2)

      addMessage({
        type: 'agent',
        text: finalText || 'No response generated.',
        query_id: payload?.query_id,
        processing_time_ms: payload?.processing_time_ms,
        agents_involved: payload?.agents_involved
      })

      setConnectionStatus('Connected')
    } catch (err) {
      if (err.name === 'AbortError') {
        setConnectionStatus('Connected')
        return
      }

      console.error('Query error:', err)

      addMessage({
        type: 'system',
        text: `Could not reach the agent service at ${agentBase}. ${err.message}`,
        isSystem: true
      })

      setConnectionStatus('Disconnected')
    } finally {
      if (abortRef.current === controller) {
        abortRef.current = null
      }
      setLoading(false)
    }
  }, [
    input,
    loading,
    messages,
    agentBase,
    conversationId,
    addMessage,
    abortRequest
  ])

  // Cleanup when the component unmounts
  useEffect(() => {
    return () => {
      if (abortRef.current) {
        abortRef.current.abort()
        abortRef.current = null
      }
    }
  }, [])

  // Cancel current request
  function cancelRequest() {
    abortRequest()
    setLoading(false)
    setConnectionStatus('Connected')

    addMessage({
      type: 'system',
      text: 'Request cancelled.',
      isSystem: true
    })
  }

  return (
    <div style={{
      display: 'flex',
      flexDirection: 'column',
      height: '100%',
      width: '100%',
      background: '#161625',
      color: '#fff',
      borderRadius: 12,
      overflow: 'hidden'
    }}>

      {/* Header */}
      <div style={{
        padding: '14px 16px',
        background: '#202035',
        display: 'flex',
        justifyContent: 'space-between',
        alignItems: 'center',
        borderBottom: '1px solid #35354a'
      }}>
        <div>
          <h3 style={{
            margin: 0,
            fontSize: '1rem'
          }}>
            🔥 Fire Intelligence Chat
          </h3>

          <div style={{
            fontSize: '0.72rem',
            color: '#aaa',
            marginTop: 5
          }}>
            ● {connectionStatus}
          </div>
        </div>

        {onClose && (
          <button
            onClick={onClose}
            title="Close chat"
            style={{
              background: 'transparent',
              border: 'none',
              color: '#aaa',
              fontSize: '1.4rem',
              cursor: 'pointer',
              padding: '2px 8px'
            }}
          >
            ×
          </button>
        )}
      </div>

      {/* Messages */}
      <div
        className="chat-messages"
        style={{
          flex: 1,
          minHeight: 0,
          overflowY: 'auto',
          padding: 12,
          background: '#1a1a2e'
        }}
      >
        {messages.length === 0 && !loading && (
          <div style={{
            color: '#888',
            fontSize: '0.8rem',
            padding: 12,
            textAlign: 'center'
          }}>
            Ask about active fires, alert tiers, FRP hotspots or regional
            fire statistics.
          </div>
        )}

        {messages.map(msg => {
          const isUser = msg.type === 'user'
          const isSystem = msg.isSystem === true

          const bg = isUser
            ? '#0d6efd'
            : isSystem
              ? '#55556b'
              : '#247a4b'

          const align = isUser || isSystem
            ? 'flex-end'
            : 'flex-start'

          return (
            <div
              key={msg.id}
              style={{
                display: 'flex',
                flexDirection: 'column',
                alignItems: align,
                marginBottom: 12
              }}
            >
              <div style={{
                maxWidth: '85%',
                padding: '9px 12px',
                background: bg,
                color: '#fff',
                borderRadius: 12,
                fontSize: '0.85rem',
                lineHeight: 1.5,
                wordBreak: 'break-word',
                whiteSpace: 'pre-wrap'
              }}>
                {msg.text}
              </div>

              {(msg.processing_time_ms ||
                msg.agents_involved ||
                msg.query_id) && (
                <div style={{
                  marginTop: 4,
                  fontSize: '0.65rem',
                  color: '#888',
                  maxWidth: '85%',
                  overflowWrap: 'anywhere'
                }}>
                  {msg.processing_time_ms
                    ? `${Math.round(msg.processing_time_ms)}ms `
                    : ''}

                  {msg.agents_involved
                    ? `(${msg.agents_involved.join(', ')}) `
                    : ''}

                  {msg.query_id
                    ? `(${msg.query_id})`
                    : ''}
                </div>
              )}
            </div>
          )
        })}

        {loading && (
          <div style={{
            color: '#aaa',
            fontSize: '0.8rem',
            padding: 8
          }}>
            🤖 Processing your query...
          </div>
        )}

        <div ref={messagesEndRef} />
      </div>

      {/* Input */}
      <div style={{
        padding: 12,
        background: '#202035',
        borderTop: '1px solid #35354a'
      }}>
        <form
          onSubmit={sendMessage}
          style={{
            display: 'flex',
            gap: 8
          }}
        >
          <input
            type="text"
            value={input}
            onChange={e => setInput(e.target.value)}
            placeholder="Ask about wildfire intelligence..."
            disabled={loading}
            style={{
              flex: 1,
              minWidth: 0,
              padding: '10px 14px',
              border: '1px solid #444',
              borderRadius: 20,
              fontSize: '0.85rem',
              background: '#2a2a3e',
              color: '#fff',
              outline: 'none'
            }}
          />

          {loading ? (
            <button
              type="button"
              onClick={cancelRequest}
              style={{
                padding: '0 14px',
                background: '#dc3545',
                color: '#fff',
                border: 'none',
                borderRadius: 20,
                cursor: 'pointer'
              }}
            >
              Stop
            </button>
          ) : (
            <button
              type="submit"
              disabled={!input.trim()}
              style={{
                padding: '0 18px',
                background: '#0d6efd',
                color: '#fff',
                border: 'none',
                borderRadius: 20,
                cursor: input.trim() ? 'pointer' : 'not-allowed',
                opacity: input.trim() ? 1 : 0.5
              }}
            >
              Send
            </button>
          )}
        </form>
      </div>

    </div>
  )
}

export default Chat
