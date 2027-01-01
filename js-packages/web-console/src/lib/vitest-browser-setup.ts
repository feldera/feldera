import Dayjs from 'dayjs'
import duration from 'dayjs/plugin/duration'
import { beforeAll } from 'vitest'
import { userEvent } from 'vitest/browser'
import '../routes/layout.css'

Dayjs.extend(duration)

// The page keeps the pointer where the previous test file left it, and an element there gets its
// hover look. So each file starts with the pointer in the bottom right corner.
beforeAll(async () => {
  const corner = document.createElement('div')
  corner.style.cssText = 'position: fixed; right: 0; bottom: 0; width: 1px; height: 1px'
  document.body.append(corner)
  await userEvent.hover(corner)
  corner.remove()
})
