import { defineConfig } from 'vite'

const streamingApi = process.env.STREAMING_API_URL || 'http://localhost:9992'
const agentsApi = process.env.AGENTS_API_URL || 'http://localhost:6942'

export default defineConfig({
  server: {
    host: '0.0.0.0',
    port: 9991,
    strictPort: true,
    proxy: {
      '/dashboard': {
        target: streamingApi,
        changeOrigin: true,
        rewrite: () => '/',
      },
      '/api': {
        target: streamingApi,
        changeOrigin: true,
      },
      '/agent': {
        target: agentsApi,
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/agent/, ''),
      },
    },
  },
})
