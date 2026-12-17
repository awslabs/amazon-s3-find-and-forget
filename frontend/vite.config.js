import basicSsl from "@vitejs/plugin-basic-ssl";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

export default defineConfig({
  // The deployed API only allows https origins: basicSsl makes the dev server
  // use a self-signed certificate
  plugins: [react(), basicSsl()],
  build: { outDir: "build" },
  server: { port: 3000 },
  test: {
    environment: "jsdom",
    globals: true,
    include: ["src/__tests__/**/*.{js,jsx}"],
    setupFiles: ["src/setupTests.js"],
    env: { VITE_REPO_URL: "https://example.com/repo" },
    // Cloudscape ships CSS imports that Node cannot load natively
    server: { deps: { inline: [/@cloudscape-design/] } }
  }
});
