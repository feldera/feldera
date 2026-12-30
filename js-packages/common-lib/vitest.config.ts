import { defineConfig } from 'vitest/config'
import { vitestTimeouts } from '../test-settings.mts'

export default defineConfig({
  test: {
    ...vitestTimeouts,
    include: ['src/**/*.spec.ts'],
    environment: 'node'
  }
})
