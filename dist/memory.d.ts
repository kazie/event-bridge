import type { Bridge } from './types.ts';
/**
 * A bridge without a server, for tests and stories: clients of the same hub get each other's messages, as clients of
 * a real bridge do.
 */
export declare class MemoryHub {
    private readonly connections;
    private readonly lastSeq;
    createClient(): Bridge;
    /** What the bridge does with a frame. */
    private handle;
}
