/**
 * This device's clock, in ms since 1970. The only place that asks for the time. Not `performance.now()`, which stands
 * still while a phone sleeps.
 */
export declare function deviceTime(): number;
/** The bridge's clock, worked out as NTP does: from when we asked, what it answered, and when that arrived. */
export declare class Clock {
    /** What to add to our clock. */
    private offset;
    private errorWhenMeasured;
    private measuredAt;
    now(): number;
    /** How many ms `now()` may be off, at most. */
    get error(): number;
    /** The bridge said that it was `time` at some moment after `askedAt`, and we have just heard it. */
    measure(askedAt: number, time: number): void;
}
