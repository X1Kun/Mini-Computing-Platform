import { defineConfig } from 'vite'

const proxy = {
  '/api': process.env.MINI_AI_API_URL || 'http://127.0.0.1:8080',
}

export default defineConfig({
  esbuild: { jsx: 'automatic' },
  optimizeDeps: { include: ['react/jsx-runtime', 'react/jsx-dev-runtime'] },
  server: { host: '127.0.0.1', proxy },
  preview: { host: '127.0.0.1', proxy },
})
