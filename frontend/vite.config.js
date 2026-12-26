import { defineConfig } from 'vite'

const target = process.env.AGENTX_API_TARGET || process.env.VITE_API_BASE || 'http://127.0.0.1:8080'

export default defineConfig({
  root: '.',
  build: {
    outDir: 'dist',
  },
  server: {
    port: 3030,
    host: '0.0.0.0',
    // Proxy API calls to the Rust backend in dev mode.
    proxy: {
      '/api': { target, changeOrigin: true, ws: true },
      '^/(health|threads|runs|schedules)(/|\\?|$)': {
        target,
        changeOrigin: true,
        configure(proxy) {
          proxy.on('proxyRes', (upstream, request, response) => {
            if (!upstream.headers['content-type']?.startsWith('text/event-stream')) return
            // A broken pipe must reach the reader, or it will never reconnect.
            // http-proxy copies the headers after proxyRes, but doesn't send
            // them until the first data frame, which can be a late heartbeat.
            queueMicrotask(() => { if (!response.headersSent && !response.destroyed) response.flushHeaders() })
            upstream.once('aborted', () => response.destroy())
            response.once('close', () => upstream.destroy())
          })
        },
      },
    },
  },
})
