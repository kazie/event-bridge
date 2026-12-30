import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { Clock } from '../src/clock.ts'

const START = 1_800_000_000_000

/** The bridge's clock, which this device's is 3 minutes behind. */
let bridgeTime: number
let clock: Clock

function pass(ms: number): void {
  vi.advanceTimersByTime(ms)
  bridgeTime += ms
}

function measure(there: number, back: number): void {
  const askedAt = Date.now()
  pass(there)
  const time = bridgeTime
  pass(back)
  clock.measure(askedAt, time)
}

const actualError = () => Math.abs(clock.now() - bridgeTime)

beforeEach(() => {
  vi.useFakeTimers({ now: START })
  bridgeTime = START + 180_000
  clock = new Clock()
})
afterEach(() => vi.useRealTimers())

it('is this device’s clock until the first answer', () => {
  expect([clock.now(), clock.error]).toEqual([START, Infinity])
})

it('is never further off than it says, however uneven the way there and back', () => {
  for (const [there, back] of [
    [0, 0],
    [20, 20],
    [400, 10],
    [10, 400],
    [0, 3000],
  ] as const) {
    clock = new Clock()
    measure(there, back)
    expect(actualError()).toBeLessThanOrEqual(clock.error)
    expect(clock.error).toBeCloseTo((there + back) / 2 + 1)
  }
})

it('keeps the best measurement', () => {
  measure(900, 20)
  measure(12, 10)
  measure(20, 900)
  expect(clock.error).toBeLessThan(13)
  expect(actualError()).toBeLessThanOrEqual(1)
})

it('trusts a measurement less as it gets older, and then takes a worse one', () => {
  measure(5, 5)
  const { error } = clock
  pass(60_000)
  expect(clock.error).toBeCloseTo(error + 6)
  measure(10, 0)
  measure(16, 0)
  expect(clock.error).toBeCloseTo(6)
  pass(600_000)
  measure(30, 30)
  expect(clock.error).toBeCloseTo(31)
})

it.each([
  ['forward', 3_600_000],
  ['back', -3_600_000],
])('notices that this device’s clock was set %s', (_, change) => {
  measure(5, 5)
  vi.setSystemTime(Date.now() + change)
  measure(200, 100)
  expect(actualError()).toBeLessThanOrEqual(clock.error)
  expect(clock.error).toBeCloseTo(151)
})

it('ignores an answer during which the clock was set back', () => {
  measure(5, 5)
  const askedAt = Date.now()
  vi.setSystemTime(askedAt - 1000)
  clock.measure(askedAt, bridgeTime)
  measure(5, 5)
  expect(actualError()).toBeLessThanOrEqual(clock.error)
})
