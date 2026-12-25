import { defineConfig } from 'vitest/config';

const project = (name: string, include: string[], extra: object = {}) => ({
  test: { name, include, environment: 'node', ...extra },
});

export default defineConfig({
  test: {
    projects: [
      project('unit', ['test/unit/**/*.test.ts']),
      // Needs the cluster of compose.yaml.
      project('cluster', ['test/cluster/**/*.test.ts'], { testTimeout: 30_000, hookTimeout: 30_000 }),
      project('personas', ['test/personas/**/*.test.ts'], { testTimeout: 45_000, hookTimeout: 45_000 }),
    ],
  },
});
