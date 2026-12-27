import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  /* config options here */
  cacheComponents: true,
  partialPrefetching: true,
  turbopack: {
    rules: {
      "*.css": {
        loaders: ["@tailwindcss/turbopack"],
        as: "*.css",
      },
    },
  },
  webpack(config, { dev }) {
    const patchCssRule = (rule: unknown): void => {
      if (!rule || typeof rule !== "object") return;
      const r = rule as {
        oneOf?: unknown[];
        test?: unknown;
        use?: unknown;
      };
      if (Array.isArray(r.oneOf)) {
        for (const sub of r.oneOf) patchCssRule(sub);
        return;
      }
      if (
        r.test instanceof RegExp &&
        r.test.test("globals.css") &&
        Array.isArray(r.use) &&
        !r.use.some(
          (entry) =>
            typeof entry === "object" &&
            entry !== null &&
            "loader" in entry &&
            String((entry as { loader?: unknown }).loader).includes(
              "@tailwindcss/turbopack"
            )
        )
      ) {
        r.use.push({
          loader: "@tailwindcss/turbopack",
          options: { base: process.cwd(), optimize: !dev },
        });
      }
    };
    if (Array.isArray(config.module?.rules)) {
      for (const rule of config.module.rules) patchCssRule(rule);
    }
    return config;
  },
};

export default nextConfig;
