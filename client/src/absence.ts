/** The most that `setTimeout` can wait: 25 days, as good as forever. Anything longer would be over at once. */
const MAX_PATIENCE = 2 ** 31 - 1

/** Those who went missing at the same moment. */
interface Wait {
  readonly ids: Set<string>
  readonly timer: ReturnType<typeof setTimeout>
}

/** Which of the members that a game expects have been missing for too long. */
export class Absence {
  /** Another set at every change, for those who compare. */
  gone: ReadonlySet<string> = new Set()
  private expected: ReadonlySet<string> = new Set()
  private patience = 0
  /** For everyone who is missing, also after the time was up. */
  private readonly waits = new Map<string, Wait>()

  constructor(
    private readonly isReady: () => boolean,
    private readonly catchUp: (then: () => void) => void,
    private readonly onGone: () => void,
  ) {}

  expect(ids: Iterable<string>, patience: number): void {
    this.expected = new Set(ids)
    if (patience === this.patience) return
    this.patience = patience
    // Those who are gone stay so: they have been missing for too long already.
    for (const [id, wait] of this.waits) if (!this.gone.has(id)) this.stop(id, wait)
  }

  /** While we can't know who is there, nobody counts as missing, so after that every wait starts over. */
  update(members: readonly { id: string }[]): void {
    const missing = new Set(this.isReady() ? this.expected : [])
    for (const { id } of members) missing.delete(id)
    for (const [id, wait] of this.waits) if (!missing.delete(id)) this.stop(id, wait)
    const stillGone = [...this.gone].filter((id) => this.waits.has(id))
    if (stillGone.length < this.gone.size) this.gone = new Set(stillGone)
    // What is left are those who weren't missing before.
    if (missing.size > 0) this.wait(missing)
  }

  private stop(id: string, { ids, timer }: Wait): void {
    this.waits.delete(id)
    ids.delete(id)
    if (ids.size === 0) clearTimeout(timer)
  }

  /** One timer for all of them, so that the game hears of them once: after a restart that can be many. */
  private wait(ids: Set<string>): void {
    const timeUp = () => {
      // They are back, or no longer expected.
      if (ids.size === 0) return
      if (!this.isReady()) return this.wait(ids)
      this.gone = new Set([...this.gone, ...ids])
      this.onGone()
    }
    // The timer may be overdue because we slept, and some of them back meanwhile. So the bridge has the last word.
    const timer = setTimeout(() => this.catchUp(timeUp), Math.min(this.patience, MAX_PATIENCE))
    for (const id of ids) this.waits.set(id, { ids, timer })
  }
}
