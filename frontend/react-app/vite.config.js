import { defineConfig } from 'vite'

// Vite config with dev proxy so `/api/*` routes are forwarded to local inference server
// and `/agent/*` routes are forwarded to the agent loop Flask app (port 6942)
export default defineConfig({
  server: {
    port: 9991,
    proxy: {
      '/api': {
        target: 'http://localhost:8000',
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, '')
      },
      '/agent': {
        target: 'http://localhost:6942',
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/agent/, '')
      },
      // streaming monitoring API (JSON + SSE) on :9992 — used by the 3D map page
      '/stream': {
        target: 'http://localhost:9992',
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/stream/, '')
      }
    }
  }
})