import { BaseClient } from './base.ts';
export type * from './types.ts';
/** A connection to the bridge that comes back by itself, with its subscriptions and rooms. */
export declare class BridgeClient extends BaseClient {
    private readonly url;
    private socket;
    private readonly clock;
    /** The pings that haven't been answered yet, with what to do then. The answers come in the same order. */
    private pings;
    private pingsToGo;
    private pingTimer?;
    private answerTimer?;
    /**
     * Doubled each time it was too short: a large state can hold up the answers on a slow connection, and is sent again on
     * the next.
     */
    private answerTimeout;
    /** When we last ran, as far as we have noted it. */
    private ranAt;
    /**
     * Since we slept, until the bridge has answered a ping from after that: how many answers to earlier ones may still
     * come first. Counted, because the device's clock may be set just then.
     */
    private staleAnswers?;
    private readonly closing;
    constructor(url: string);
    now(): number;
    get clockError(): number;
    protected disconnect(): void;
    private connect;
    /** Lets go of a socket, which has nothing to say to us any more. */
    private drop;
    /** At once: `socket.reconnect()` would sit out the wait for the next attempt. */
    private reconnect;
    /** Hidden or left, we may not run again, so what still waits goes now. */
    private readonly hide;
    /** The network or the tab is back. */
    private readonly wakeUp;
    /**
     * After sleep, others may have come and gone, and the connection may be dead, which nobody tells us. So we aren't awake
     * until the bridge has answered. Asked whenever a room's `ready` is, which may be the first thing to run.
     */
    protected isAwake(): boolean;
    /** To be called whenever we get to run. */
    private noticeSleep;
    private askAfterWaking;
    /** Not from when we come back until the bridge has answered, however short it was. */
    protected isTrusted(): boolean;
    protected catchUp(then: () => void): void;
    private ping;
    private waitForAnswer;
    private answered;
    private stopPinging;
    private stopWaiting;
    protected transmit(frame: string): boolean;
}
