import { defineConfig } from 'vitest/config';

const project = (name: string, include: string[], extra: object = {}) => ({
  test: { name, include, environment: 'node', ...extra },
});

const sweep = { globalSetup: ['test/support/sweep.ts'] };

export default defineConfig({
  test: {
    projects: [
      project('unit', ['test/unit/**/*.test.ts']),
      // Needs the cluster of compose.yaml.
      project('cluster', ['test/cluster/**/*.test.ts'], {
        testTimeout: 60_000,
        hookTimeout: 30_000,
        setupFiles: ['test/support/record-calls.ts'],
        ...sweep,
      }),
      // Changes the cluster itself, so it runs alone.
      project('disruptive', ['test/disruptive/**/*.test.ts'], {
        fileParallelism: false,
        testTimeout: 90_000,
        setupFiles: ['test/support/record-calls.ts'],
        ...sweep,
      }),
      // Reads what the live tests called, so it runs after them.
      project('coverage', ['test/coverage/**/*.test.ts']),
      project('personas', ['test/personas/**/*.test.ts'], { testTimeout: 45_000, hookTimeout: 45_000, ...sweep }),
    ],
  },
});
