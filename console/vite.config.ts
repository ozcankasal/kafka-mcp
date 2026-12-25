import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

// The gateway serves the built files. During development, vite forwards the API to it.
const gateway = process.env.GATEWAY ?? 'http://localhost:8787';

export default defineConfig({
  plugins: [react()],
  // The content security policy of the gateway allows no inline styles, scripts or data: fonts.
  build: { assetsInlineLimit: 0, modulePreload: { polyfill: false }, target: 'es2023' },
  server: { port: 5173, proxy: { '/api': { target: gateway, headers: { origin: gateway } } } },
});
