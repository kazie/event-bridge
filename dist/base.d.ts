import { type ServerFrame } from './protocol.ts';
import type { Bridge, ConnectionStatus, MessageHandler, PublishOptions, Room } from './types.ts';
/** What a client of the bridge does, however its frames get there. */
export declare abstract class BaseClient implements Bridge {
    status: ConnectionStatus;
    private readonly handlers;
    private readonly rooms;
    private readonly statusListeners;
    private queue;
    protected constructor(status: ConnectionStatus);
    /** Returns whether there was a connection to send it over. */
    protected abstract transmit(frame: string): boolean;
    protected abstract disconnect(): void;
    abstract now(): number;
    abstract readonly clockError: number;
    close(): void;
    /** The returned function takes back this call, even if the same handler was also given in another. */
    subscribe(topic: string, handler: MessageHandler): () => void;
    publish(topic: string, data: unknown, options?: PublishOptions): boolean;
    join(topic: string, member: {
        id: string;
        info?: unknown;
    }): Room;
    onStatus(listener: (status: ConnectionStatus) => void): () => void;
    /**
     * Returns whether the frame was sent now. If not, `keep` asks to send it later. Subscriptions and rooms need no
     * keeping: `connected` catches up on them.
     */
    private send;
    /** There is a connection, the first or a new one. */
    protected connected(): void;
    protected disconnected(): void;
    /** The bridge has refused something that may have been a state. It doesn't say which. */
    protected refusedState(): void;
    protected receive(frame: ServerFrame): void;
    private setStatus;
    protected warn(message: string): void;
}
