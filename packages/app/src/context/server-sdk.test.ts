import { describe, expect, test } from "bun:test"
import { resumeStreamAfterPageShow, shouldResyncAfterVisibility } from "./server-sdk"

describe("resumeStreamAfterPageShow", () => {
  test("restarts a stream only after a back-forward cache restore", () => {
    let starts = 0
    const start = () => starts++

    resumeStreamAfterPageShow({ persisted: false } as PageTransitionEvent, start)
    resumeStreamAfterPageShow({ persisted: true } as PageTransitionEvent, start)

    expect(starts).toBe(1)
  })
})

describe("shouldResyncAfterVisibility", () => {
  test("skips short hidden intervals while the stream is fresh", () => {
    expect(
      shouldResyncAfterVisibility({ hiddenAt: 1_000, lastEventAt: 1_900, now: 2_000, heartbeatTimeout: 15_000 }),
    ).toBe(false)
  })

  test("resyncs after a mobile-style hidden interval", () => {
    expect(
      shouldResyncAfterVisibility({ hiddenAt: 1_000, lastEventAt: 1_500, now: 2_500, heartbeatTimeout: 15_000 }),
    ).toBe(true)
  })

  test("resyncs when the stream is stale without a hidden timestamp", () => {
    expect(
      shouldResyncAfterVisibility({ hiddenAt: undefined, lastEventAt: 1_000, now: 20_000, heartbeatTimeout: 15_000 }),
    ).toBe(true)
  })
})
