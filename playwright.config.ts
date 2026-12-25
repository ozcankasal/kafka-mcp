import { defineConfig } from '@playwright/test';

/** Needs the cluster of compose.yaml and a built console. Every worker starts a gateway of its own. */
export default defineConfig({
  testDir: 'test/e2e',
  outputDir: 'test-results',
  globalTeardown: './test/support/sweep.ts',
  // The tests of one file can build on each other.
  fullyParallel: false,
  workers: 4,
  timeout: 30_000,
  expect: { timeout: 8_000 },
  forbidOnly: Boolean(process.env.CI),
  reporter: process.env.CI ? [['github'], ['list']] : 'list',
  use: {
    channel: 'chrome',
    viewport: { width: 1360, height: 900 },
    trace: 'retain-on-failure',
    actionTimeout: 8_000,
  },
});
