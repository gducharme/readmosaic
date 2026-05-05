const { defineConfig } = require('@playwright/test');

module.exports = defineConfig({
  testDir: './tests',
  testMatch: '**/*.playwright.test.js',
  timeout: 30_000,
  use: {
    actionTimeout: 5_000,
    navigationTimeout: 10_000,
  },
});
