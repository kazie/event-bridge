import type { Bridge, ConnectionStatus, MessageHandler, PublishOptions } from './types.ts';
export type ServerFrame = {
    op: 'message';
    topic: string;
    seq: number;
    data: unknown;
} | {
    op: 'error';
    message: string;
};
/** What a client of the bridge does, however its frames get there. */
export declare abstract class BaseClient implements Bridge {
    status: ConnectionStatus;
    private readonly handlers;
    private readonly statusListeners;
    protected constructor(status: ConnectionStatus);
    /** Returns whether the frame was sent now. If not, `keep` asks to send it later. */
    protected abstract send(frame: string, keep?: boolean): boolean;
    abstract close(): void;
    /** The returned function takes back this call, even if the same handler was also given in another. */
    subscribe(topic: string, handler: MessageHandler): () => void;
    publish(topic: string, data: unknown, options?: PublishOptions): boolean;
    onStatus(listener: (status: ConnectionStatus) => void): () => void;
    protected subscribeAgain(): void;
    /** Needs no queue: while disconnected this does nothing, and `subscribeAgain` catches up. */
    private tell;
    protected receive(frame: ServerFrame): void;
    protected setStatus(status: ConnectionStatus): void;
    protected warn(message: string): void;
    /** Each callback may add or remove others, close the client, or throw. */
    private callEach;
}
