import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// The UI calls /api/...; the dev server strips the prefix and forwards to the review API.
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/api": {
        target: "http://127.0.0.1:8000",
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, ""),
      },
    },
  },
  test: { environment: "node", include: ["src/**/*.test.ts"] },
});
