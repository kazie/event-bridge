import { BaseClient } from './base.ts';
export type * from './types.ts';
/** A connection to the bridge that comes back by itself, with its subscriptions and rooms. */
export declare class BridgeClient extends BaseClient {
    private readonly url;
    private socket;
    private readonly clock;
    /** When the pings were sent that haven't been answered yet. The answers come in the same order. */
    private pings;
    private pingsToGo;
    private pingTimer?;
    private answerTimer?;
    /**
     * Doubled each time it was too short: a large state can hold up the answers on a slow connection, and is sent again on
     * the next.
     */
    private answerTimeout;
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
    /** The network or the tab is back. */
    private readonly wakeUp;
    private ping;
    private answered;
    private stopPinging;
    private stopWaiting;
    protected transmit(frame: string): boolean;
}
