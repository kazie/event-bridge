import { BaseClient } from './base.ts';
export type * from './types.ts';
/** A connection to the bridge that comes back by itself, with its subscriptions. */
export declare class BridgeClient extends BaseClient {
    private readonly url;
    private socket;
    private queue;
    private readonly closing;
    constructor(url: string);
    close(): void;
    private connect;
    /** Skips the rest of the wait for the next attempt, once the network or the tab is back. */
    private readonly retryNow;
    protected send(frame: string, keep?: boolean): boolean;
}
