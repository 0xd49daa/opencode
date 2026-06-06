import { afterEach, describe, expect } from "bun:test"
import { Effect, Queue, Schema, Stream } from "effect"
import * as Log from "@opencode-ai/core/util/log"
import { GlobalBus } from "../../src/bus/global"
import { GlobalPaths } from "../../src/server/routes/instance/httpapi/groups/global"
import { resetDatabase } from "../fixture/db"
import { disposeAllInstances } from "../fixture/fixture"
import { testEffect } from "../lib/effect"
import { httpApiLayer, request } from "./httpapi-layer"

void Log.init({ print: false })

const Payload = Schema.Struct({
  type: Schema.String,
  properties: Schema.Unknown,
})

const SseData = Schema.Struct({
  directory: Schema.optional(Schema.String),
  payload: Payload,
})

const SseMessage = Schema.Struct({
  id: Schema.optional(Schema.String),
  data: SseData,
})

const decodeSseMessage = (value: Uint8Array) => {
  const text = new TextDecoder().decode(value)
  const data = /^data:\s*(.*)$/m.exec(text)?.[1]
  if (!data) throw new Error(`SSE event missing data: ${text}`)
  return Schema.decodeUnknownSync(SseMessage)({
    id: /^id:\s*(.*)$/m.exec(text)?.[1],
    data: JSON.parse(data),
  })
}

const readEvent = (reader: Queue.Dequeue<Uint8Array>) =>
  Effect.gen(function* () {
    const value = yield* Queue.take(reader).pipe(
      Effect.timeoutOrElse({
        duration: "5 seconds",
        orElse: () => Effect.fail(new Error("timed out waiting for global event")),
      }),
    )
    return decodeSseMessage(value)
  })

const openGlobalEventStream = (init?: RequestInit) =>
  Effect.gen(function* () {
    const response = yield* request(GlobalPaths.event, init)
    const reader = yield* Queue.unbounded<Uint8Array>()
    yield* response.stream.pipe(Stream.runForEach((value) => Queue.offer(reader, value)), Effect.forkScoped)
    return { response, reader }
  })

afterEach(async () => {
  await disposeAllInstances()
  await resetDatabase()
})

const it = testEffect(httpApiLayer)

describe("global event replay", () => {
  it.live("assigns ids to global events and replays missed events", () =>
    Effect.gen(function* () {
      const first = new AbortController()
      yield* Effect.addFinalizer(() => Effect.sync(() => first.abort()))
      const initial = yield* openGlobalEventStream({ signal: first.signal })

      expect(initial.response.status).toBe(200)
      expect(initial.response.headers["content-type"]).toContain("text/event-stream")

      const connected = yield* readEvent(initial.reader)
      expect(connected.id).toBeUndefined()
      expect(connected.data.payload.type).toBe("server.connected")

      GlobalBus.emit("event", {
        directory: "global",
        payload: { type: "test.global.first", properties: { marker: "first" } },
      })

      const live = yield* readEvent(initial.reader)
      expect(live.id).toMatch(/^\d+$/)
      expect(live.data.payload.type).toBe("test.global.first")
      if (!live.id) throw new Error("live event missing id")
      first.abort()

      GlobalBus.emit("event", {
        directory: "global",
        payload: { type: "test.global.second", properties: { marker: "second" } },
      })

      const replayed = yield* openGlobalEventStream({ headers: { "Last-Event-ID": live.id } })
      yield* readEvent(replayed.reader)
      const missed = yield* readEvent(replayed.reader)

      if (!missed.id) throw new Error("replayed event missing id")
      expect(Number(missed.id)).toBeGreaterThan(Number(live.id))
      expect(missed.data.payload.type).toBe("test.global.second")
    }),
  )
})
