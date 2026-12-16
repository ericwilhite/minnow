import { defineConfig, mergeConfig } from "vite";
import library from "./vite.library.config.ts";

/**
 * The library runner's server, cross-origin isolated: the owner latency lane needs fine timers
 * (5 µs Chromium, 20 µs Firefox and WebKit, storage probe), which browsers grant only to isolated
 * pages.
 */
export default mergeConfig(
  library,
  defineConfig({
    plugins: [
      {
        name: "minnow-next-owner-isolation",
        configureServer(server) {
          server.middlewares.use((_request, response, next) => {
            response.setHeader("Cross-Origin-Opener-Policy", "same-origin");
            response.setHeader("Cross-Origin-Embedder-Policy", "require-corp");
            response.setHeader("Cross-Origin-Resource-Policy", "same-origin");
            next();
          });
        },
      },
    ],
    server: {
      headers: {
        "Cross-Origin-Opener-Policy": "same-origin",
        "Cross-Origin-Embedder-Policy": "require-corp",
        "Cross-Origin-Resource-Policy": "same-origin",
      },
    },
  }),
);
