import { defineConfig } from "vite";

export default defineConfig({
  base: "./",
  server: {
    proxy: { "/workflows": "http://127.0.0.1:8000" },
  },
});
