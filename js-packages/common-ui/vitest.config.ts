import { playwright } from '@vitest/browser-playwright'
import { defineConfig } from 'vitest/config'

// Vitest configuration of common-ui. `bun run test` runs both projects below.
//
// Monaco touches real browser APIs when it loads, so the tests that import it run in Chromium.
//   *.test.ts   browser tests
//   *.spec.ts   unit tests that run in node
export default defineConfig({
  test: {
    projects: [
      {
        extends: './vite.config.ts',
        test: {
          name: 'browser',
          include: ['src/**/*.test.ts'],
          setupFiles: ['./test/setup.ts'],
          browser: {
            enabled: true,
            provider: playwright({ contextOptions: {} }),
            headless: true,
            instances: [{ browser: 'chromium' as const }]
          }
        }
      },
      {
        test: {
          name: 'unit',
          environment: 'node',
          include: ['scripts/**/*.spec.ts', 'src/**/*.spec.ts']
        }
      }
    ]
  }
})
