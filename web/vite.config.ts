import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// The frontend always calls /api/...; in dev, Vite forwards it to the
// WebServer (in compose, nginx does the same). Same origin => no CORS.
const apiTarget = process.env.API_TARGET ?? "http://localhost:8080";

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/api": {
        target: apiTarget,
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, ""),
      },
    },
  },
});
