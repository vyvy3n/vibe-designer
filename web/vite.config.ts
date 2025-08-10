import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: 'http://localhost:8000',
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, ''),
      },
      // SSE should not use proxy websockets; simple HTTP proxy is enough
      '/workflow': {
        target: 'http://localhost:8000',
        changeOrigin: true,
      },
    },
  },
})


