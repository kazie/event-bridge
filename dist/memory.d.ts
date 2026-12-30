import type { Bridge } from './types.ts';
/**
 * A bridge without a server, for tests and stories: clients of the same hub get each other's messages, as clients of
 * a real bridge do.
 */
export declare class MemoryHub {
    /** As when the bridge has no space for more states: it refuses them, until this is `false` again. */
    isFull: boolean;
    private isRunning;
    private readonly clients;
    private readonly connections;
    private readonly lastSeq;
    private readonly states;
    private readonly rooms;
    createClient(): Bridge;
    /** As when the bridge stops: everyone is `connecting` until `start()`. It keeps only the rooms' states. */
    stop(): void;
    start(): void;
    /**
     * As when this client alone loses its connection: it is `connecting` until `reconnect()`. The others see it leave its
     * rooms 5 seconds later, if it isn't back by then.
     */
    disconnect(client: Bridge): void;
    reconnect(client: Bridge): void;
    /**
     * As when this client's page or device sleeps: its rooms aren't `ready`, and nothing arrives until `wake()`. Its timers
     * still run, as overdue ones do before anything else after sleep.
     */
    sleep(client: Bridge): void;
    /** What has happened meanwhile arrives, and then its rooms are `ready` again: a moment later, as with a real bridge. */
    wake(client: Bridge): void;
    private find;
    private connect;
    /** What the bridge does with a frame. */
    private handle;
    private publish;
    private join;
    /** Takes the connection from the member it belongs to, unless that is `except`. */
    private leave;
    private tellMembers;
}
