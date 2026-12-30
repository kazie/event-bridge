/** How far two clocks may drift apart, in ms per ms. More than usual, for the cheap ones in phones. */
const DRIFT = 0.0001;
/**
 * This device's clock, in ms since 1970. The only place that asks for the time. Not `performance.now()`, which stands
 * still while a phone sleeps.
 */
export function deviceTime() {
    // TODO: Temporal.Now.instant().epochMilliseconds, once the phones people play on have it (Safari from 27.3).
    return Date.now();
}
/** The bridge's clock, worked out as NTP does: from when we asked, what it answered, and when that arrived. */
export class Clock {
    /** What to add to our clock. */
    offset = 0;
    errorWhenMeasured = Infinity;
    measuredAt = 0;
    now() {
        return Math.round(deviceTime() + this.offset);
    }
    /** How many ms `now()` may be off, at most. */
    get error() {
        return this.errorWhenMeasured + Math.max(0, deviceTime() - this.measuredAt) * DRIFT;
    }
    /** The bridge said that it was `time` at some moment after `askedAt`, and we have just heard it. */
    measure(askedAt, time) {
        const heardAt = deviceTime();
        // Our clock was set back meanwhile.
        if (heardAt < askedAt)
            return;
        // Most likely halfway, and however uneven the way there and back, off by no more than half the round trip. The
        // clocks tell whole milliseconds, which makes one more.
        const offset = time - (askedAt + heardAt) / 2;
        const error = (heardAt - askedAt) / 2 + 1;
        // Keeps the best measurement. One that contradicts it means that a clock was set.
        const contradicts = Math.abs(offset - this.offset) > error + this.error;
        if (error > this.error && !contradicts)
            return;
        this.offset = offset;
        this.errorWhenMeasured = error;
        this.measuredAt = heardAt;
    }
}
