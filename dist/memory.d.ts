import type { Bridge } from './types.ts';
/**
 * A bridge without a server, for tests and stories: clients of the same hub get each other's messages, as clients of
 * a real bridge do.
 */
export declare class MemoryHub {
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
    private connect;
    /** What the bridge does with a frame. */
    private handle;
    private publish;
    private join;
    /** Takes the connection from the member it belongs to, unless that is `except`. */
    private leave;
    private tellMembers;
}
