import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
// Dev only: proxy API/health to the running gateway; production assets are
// served by FastAPI from app/dist (see app/main.py portal_home/assets).
export default defineConfig({
  plugins: [react()],
  server: { proxy: { '/api': 'http://127.0.0.1:4000', '/health': 'http://127.0.0.1:4000' } },
});
