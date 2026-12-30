import { type ClientFrame, type TopicFrame } from './protocol.ts';
import type { Member, MessageHandler, PublishOptions, Room, StateRefusal } from './types.ts';
/** What a room needs of its client. `send` and `publish` return whether it was sent now. */
export interface RoomClient {
    send(frame: ClientFrame): boolean;
    publish(topic: string, data: unknown, options?: PublishOptions): boolean;
    isAwake(): boolean;
    catchUp(then: () => void): void;
    forget(): void;
}
/**
 * Checked here already: the bridge refuses the whole `join` if something is wrong, so after the next lost connection
 * we would no longer be in the room.
 */
export declare function toMember(id: string, info: unknown): Member;
export declare class ClientRoom implements Room {
    readonly topic: string;
    private me;
    private readonly client;
    state: unknown;
    members: readonly Member[];
    /** The bridge has told us how the room is, on this connection. */
    private hasEntered;
    private hasLeft;
    private readonly messageHandlers;
    private readonly changeListeners;
    private readonly refusedListeners;
    private readonly absence;
    /** The state the bridge last told us, as JSON: `state` itself may be changed by those who read it. */
    private confirmed;
    /** The states we have sent that haven't come back yet, as JSON. */
    private sent;
    /** The newest state set while not ready, as JSON. */
    private waiting?;
    constructor(topic: string, me: Member, client: RoomClient);
    /** Asked for whenever it is read: a game's timers may run before anything else has noticed that we slept. */
    get ready(): boolean;
    get pending(): boolean;
    get gone(): ReadonlySet<string>;
    /** Needs no queue: while disconnected this does nothing, and the client calls it again once it is back. */
    join(): void;
    leave(): void;
    setState(state: unknown): void;
    private sendState;
    /** Sends the newest state set while not ready, unless the room has that one. */
    private sendWaiting;
    setInfo(info: unknown): void;
    send(data: unknown, options?: PublishOptions): boolean;
    onMessage(handler: MessageHandler): () => void;
    onChange(listener: () => void): () => void;
    onStateRefused(listener: (reason: StateRefusal) => void): () => void;
    expect(ids: Iterable<string>, patience: number): void;
    /** The connection is lost: what we know may be old by now. */
    disconnected(): void;
    /** We aren't `ready` until `awake`, but hear what happened meanwhile. */
    asleep(): void;
    awake(): void;
    /**
     * The bridge has refused one of them. Sent again, one that is too large would cost us every new connection too, and
     * any could replace what others have set by then.
     */
    giveUpSent(reason: StateRefusal): void;
    /** The bridge has refused the first of them: those before it have come back already. */
    giveUpFirst(reason: StateRefusal): void;
    receive(frame: TopicFrame): void;
    /** How things are, the first time or after a lost connection. */
    private enter;
    private changed;
}
