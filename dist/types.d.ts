/** `connecting` is also what a lost connection is, until it is back. `closed` is only ever our own doing. */
export type ConnectionStatus = 'connecting' | 'open' | 'closed';
export interface PublishOptions {
    /** With `echo: false`, our own subscription to the topic does not receive the message. */
    echo?: boolean;
    /**
     * Now or never, for what goes stale: drop the message while disconnected instead of sending it later. When the page
     * or the network has just come back, it is sent at once, over a connection that may be dead.
     */
    volatile?: boolean;
}
/**
 * `seq` numbers a topic's messages from 1, the same for every subscriber, so it settles who was first. It starts over
 * when the bridge restarts.
 */
export type MessageHandler = (data: unknown, seq: number) => void;
/**
 * Why the bridge refused a state. `full`: it has no space for it now, but may later. `too large`: something that we sent
 * was over the limit for a message, most likely this state, which then never fits.
 */
export type StateRefusal = 'full' | 'too large';
/** Someone in a room. */
export interface Member {
    /** Clients that join with the same id are one member, such as two tabs, or a tab before and after a reload. */
    readonly id: string;
    /** What the others should know, such as a name or role. At most 1 KiB as JSON. */
    readonly info: unknown;
}
/** A topic with a state that everyone shares, and a list of who is there. */
export interface Room {
    readonly topic: string;
    /**
     * Whether `state` and `members` are current: not before the bridge has answered, or while disconnected. After the
     * page or the device slept for more than a moment, not before the bridge has answered again.
     */
    readonly ready: boolean;
    /** The latest that anyone has set, or `null`. The same object until the next arrives, or we reconnect. */
    readonly state: unknown;
    /**
     * Including ourselves, in the order they joined, which is the same for everyone. The same array until someone changes,
     * or we reconnect.
     */
    readonly members: readonly Member[];
    /**
     * Those we `expect` who have been missing from `members` for too long. Another set at every change. Nobody is while
     * the room isn't `ready`, and when it is again, the wait starts over.
     */
    readonly gone: ReadonlySet<string>;
    /**
     * Whether a state that we have set is still on its way, and `state` one from before it. It ends when that comes back
     * or is refused, or turns out to be no longer wanted, see `setState`.
     */
    readonly pending: boolean;
    /**
     * Sets the state for everyone, now and later; the last one wins. Our own `state` changes when it comes back from the
     * bridge, so that everyone sees the same order. `null` clears it.
     *
     * While the room isn't `ready`, the newest is kept, and sent then if the state is still the one we last saw. So
     * right after joining, this sets the state of a new room, and leaves a room that has one alone.
     */
    setState(state: unknown): void;
    /**
     * Who should be here, such as all players in the state, instead of those given before. Those missing for `patience` ms
     * are `gone`, until they are back. With another `patience` than before, the waits start over.
     */
    expect(ids: Iterable<string>, patience: number): void;
    /** Changes what the others know about us. Throws if it is over 1 KiB. */
    setInfo(info: unknown): void;
    /** Publishes a message to the room. Returns whether it was sent now, rather than kept for later or dropped. */
    send(data: unknown, options?: PublishOptions): boolean;
    /** Messages, without the changes of the state. Returns a function that removes the handler. */
    onMessage(handler: MessageHandler): () => void;
    /** Called when `ready`, `state`, `members` or `gone` has changed. Returns a function that removes the listener. */
    onChange(listener: () => void): () => void;
    /**
     * Called when the bridge has refused a state of ours. It isn't sent again. After `too large`, all states on their way
     * are given up, because the bridge doesn't say what it was. Returns a function that removes the listener.
     */
    onStateRefused(listener: (reason: StateRefusal) => void): () => void;
    /** Drops a state that is still kept because the room isn't `ready`. */
    leave(): void;
}
export interface Bridge {
    readonly status: ConnectionStatus;
    /** Returns a function that unsubscribes. */
    subscribe(topic: string, handler: MessageHandler): () => void;
    /** Returns whether the message was sent now, rather than kept for later or dropped. */
    publish(topic: string, data: unknown, options?: PublishOptions): boolean;
    /**
     * Joins the topic's room as this member. A topic is either joined or subscribed to, so this throws if we have
     * already done one of them. It also throws if the topic or id is blank, over 256 characters or no valid text,
     * or the info over 1 KiB.
     */
    join(topic: string, member: {
        id: string;
        info?: unknown;
    }): Room;
    /**
     * The bridge's clock, in ms since 1970, to have one clock for everyone: for countdowns, not for who was first. It is
     * this device's clock until the first answer, which comes before any room is `ready`.
     */
    now(): number;
    /** How many ms `now()` may be off, at most. `Infinity` until the first answer. */
    readonly clockError: number;
    /** Calls the listener at every change. Returns a function that removes it. */
    onStatus(listener: (status: ConnectionStatus) => void): () => void;
    /** Leaves all rooms, and disconnects for good. */
    close(): void;
}
