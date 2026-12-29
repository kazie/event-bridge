/** `connecting` is also what a lost connection is, until it is back. `closed` is only ever our own doing. */
export type ConnectionStatus = 'connecting' | 'open' | 'closed';
export interface PublishOptions {
    /** With `echo: false`, our own subscription to the topic does not receive the message. */
    echo?: boolean;
    /** Drop the message while disconnected instead of sending it later: for what goes stale, like heartbeats. */
    volatile?: boolean;
}
/**
 * `seq` numbers a topic's messages from 1, the same for every subscriber, so it settles who was first. It starts over
 * when the bridge restarts.
 */
export type MessageHandler = (data: unknown, seq: number) => void;
export interface Bridge {
    readonly status: ConnectionStatus;
    /** Returns a function that unsubscribes. */
    subscribe(topic: string, handler: MessageHandler): () => void;
    /** Returns whether the message was sent now, rather than kept for later or dropped. */
    publish(topic: string, data: unknown, options?: PublishOptions): boolean;
    /** Calls the listener at every change. Returns a function that removes it. */
    onStatus(listener: (status: ConnectionStatus) => void): () => void;
    close(): void;
}
