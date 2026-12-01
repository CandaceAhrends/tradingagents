import path from "node:path";
import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  // this Mac's network addresses, so the dev server works when opened by IP from another machine
  allowedDevOrigins: ["10.0.0.1", "10.0.100.19"],
  cacheComponents: true,
  partialPrefetching: true,
  turbopack: {
    // this folder, not the stray package-lock.json in the home directory
    root: path.join(__dirname),
    rules: {
      "*.css": {
        loaders: ["@tailwindcss/turbopack"],
        as: "*.css",
      },
    },
  },
};

export default nextConfig;
