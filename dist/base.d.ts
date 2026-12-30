import { type ServerFrame } from './protocol.ts';
import type { Bridge, ConnectionStatus, MessageHandler, PublishOptions, Room, StateRefusal } from './types.ts';
/** What a client of the bridge does, however its frames get there. */
export declare abstract class BaseClient implements Bridge {
    status: ConnectionStatus;
    private readonly handlers;
    private readonly rooms;
    private readonly statusListeners;
    /** What waits for a connection, or for a sign that the one we have works. */
    private queue;
    protected constructor(status: ConnectionStatus);
    /** Returns whether there was a connection to send it over. */
    protected abstract transmit(frame: string): boolean;
    protected abstract disconnect(): void;
    /** Whether nothing can have passed us by in our sleep. */
    protected abstract isAwake(): boolean;
    /** Calls `then` when everything that the bridge has for us by now has arrived, unless the connection is lost first. */
    protected abstract catchUp(then: () => void): void;
    /** Whether nothing speaks against the connection, as far as we know. */
    protected isTrusted(): boolean;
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
     * Returns whether the frame was sent now. On a connection that may be dead, a message waits until we know. What comes
     * after it waits too, to stay in order, except for what we would rather `drop`.
     */
    private send;
    /** There is a connection, the first or a new one. */
    protected connected(): void;
    /** Sends what waits, as far as there is a connection. */
    protected sendQueue(): void;
    protected disconnected(): void;
    /** We have slept: others may have come and gone. Until `awake`, `isAwake()` is false. */
    protected asleep(): void;
    /** What happened in our sleep has arrived. */
    protected awake(): void;
    /** The bridge has refused something that may have been a state. It doesn't say what. */
    protected refusedState(reason: StateRefusal): void;
    protected receive(frame: ServerFrame): void;
    private setStatus;
    protected warn(message: string): void;
}
