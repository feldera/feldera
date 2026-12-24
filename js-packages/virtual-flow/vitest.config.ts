import { playwright } from '@vitest/browser-playwright'
import { defineConfig } from 'vitest/config'

// Test projects of virtual-flow:
//   *.spec.ts          unit tests in node
//   *.svelte.spec.ts   component tests in headless Chromium
export default defineConfig({
  test: {
    projects: [
      {
        test: {
          name: 'unit',
          environment: 'node',
          include: ['src/**/*.spec.ts'],
          exclude: ['src/**/*.svelte.spec.ts']
        }
      },
      {
        extends: './vite.config.ts',
        test: {
          name: 'component',
          include: ['src/**/*.svelte.spec.ts'],
          browser: {
            enabled: true,
            // With DISPLAY set, the headless browser tries to use that X server for WebGL, and gets no WebGL2.
            // Without it, WebGL2 runs on SwiftShader.
            provider: playwright({ launchOptions: { env: { ...process.env, DISPLAY: '' } } }),
            headless: true,
            instances: [{ browser: 'chromium' as const }]
          }
        }
      }
    ]
  }
})
