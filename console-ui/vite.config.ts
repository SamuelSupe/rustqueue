import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig(({ mode }) => ({
  plugins: [react()],
  server: {
    proxy: {
      '/api': 'http://127.0.0.1:4180',
      '/healthz': 'http://127.0.0.1:4180',
      '/readyz': 'http://127.0.0.1:4180',
    },
  },
  build: {
    outDir: 'dist',
    sourcemap: mode === 'development',
  },
}));
