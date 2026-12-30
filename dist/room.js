import { Absence } from './absence.js';
import { Callbacks } from './callbacks.js';
import { isName, MAX_INFO_BYTES } from './protocol.js';
/**
 * Checked here already: the bridge refuses the whole `join` if something is wrong, so after the next lost connection
 * we would no longer be in the room.
 */
export function toMember(id, info) {
    if (!isName(id))
        throw new Error('Invalid member: its id is blank, over 256 characters or no valid text');
    // JSON right away: the caller may change it before we join again.
    const json = JSON.stringify(info ?? null);
    if (new TextEncoder().encode(json).length > MAX_INFO_BYTES) {
        throw new Error('Invalid member: its info is over 1 KiB');
    }
    return { id, info: JSON.parse(json) };
}
const NOBODY = new Set();
const same = (one, other) => JSON.stringify(one) === JSON.stringify(other);
export class ClientRoom {
    topic;
    me;
    client;
    state = null;
    members = [];
    /** The bridge has told us how the room is, on this connection. */
    hasEntered = false;
    hasLeft = false;
    messageHandlers = new Callbacks();
    changeListeners = new Callbacks();
    refusedListeners = new Callbacks();
    absence = new Absence(() => this.ready, (then) => this.client.catchUp(then), () => this.changed());
    /** The state the bridge last told us, as JSON: `state` itself may be changed by those who read it. */
    confirmed = 'null';
    /** The states we have sent that haven't come back yet, as JSON. */
    sent = [];
    /** The newest state set while not ready, as JSON. */
    waiting;
    constructor(topic, me, client) {
        this.topic = topic;
        this.me = me;
        this.client = client;
        this.join();
    }
    /** Asked for whenever it is read: a game's timers may run before anything else has noticed that we slept. */
    get ready() {
        return this.hasEntered && this.client.isAwake();
    }
    get pending() {
        return this.waiting !== undefined || this.sent.length > 0;
    }
    get gone() {
        return this.ready ? this.absence.gone : NOBODY;
    }
    /** Needs no queue: while disconnected this does nothing, and the client calls it again once it is back. */
    join() {
        if (!this.hasLeft)
            this.client.send({ op: 'join', topic: this.topic, ...this.me });
    }
    leave() {
        if (this.hasLeft)
            return;
        this.hasLeft = true;
        this.hasEntered = false;
        this.absence.update([]);
        this.client.send({ op: 'unsubscribe', topic: this.topic });
        this.client.forget();
    }
    setState(state) {
        const data = state ?? null;
        // JSON right away: the caller may change it before it is sent.
        this.waiting = this.ready ? undefined : JSON.stringify(data);
        if (this.ready)
            this.sendState(data);
    }
    sendState(data) {
        this.sent.push(JSON.stringify(data));
        this.client.send({ op: 'publish', topic: this.topic, data, state: true });
    }
    /** Sends the newest state set while not ready, unless the room has that one. */
    sendWaiting() {
        const newest = this.waiting;
        this.waiting = undefined;
        if (newest !== undefined && newest !== this.confirmed)
            this.sendState(JSON.parse(newest));
    }
    setInfo(info) {
        this.me = toMember(this.me.id, info);
        this.join();
    }
    send(data, options) {
        return !this.hasLeft && this.client.publish(this.topic, data, options);
    }
    onMessage(handler) {
        const remove = this.messageHandlers.add(handler);
        return () => void remove();
    }
    onChange(listener) {
        const remove = this.changeListeners.add(listener);
        return () => void remove();
    }
    onStateRefused(listener) {
        const remove = this.refusedListeners.add(listener);
        return () => void remove();
    }
    expect(ids, patience) {
        this.absence.expect(ids, patience);
        this.absence.update(this.members);
    }
    /** The connection is lost: what we know may be old by now. */
    disconnected() {
        if (!this.hasEntered)
            return;
        this.hasEntered = false;
        this.changed();
    }
    /** We aren't `ready` until `awake`, but hear what happened meanwhile. */
    asleep() {
        if (this.hasEntered)
            this.changed();
    }
    awake() {
        if (!this.hasEntered)
            return;
        this.sendWaiting();
        this.changed();
    }
    /**
     * The bridge has refused one of them. Sent again, one that is too large would cost us every new connection too, and
     * any could replace what others have set by then.
     */
    giveUpSent(reason) {
        if (this.sent.length === 0)
            return;
        this.sent = [];
        this.refusedListeners.call([reason], () => this.hasLeft);
    }
    /** The bridge has refused the first of them: those before it have come back already. */
    giveUpFirst(reason) {
        if (this.sent.shift() !== undefined)
            this.refusedListeners.call([reason], () => this.hasLeft);
    }
    receive(frame) {
        if (frame.op === 'room')
            return this.enter(frame.state, frame.members);
        // From before we left and joined again.
        if (!this.hasEntered)
            return;
        if (frame.op === 'message') {
            if (!frame.state) {
                return this.messageHandlers.call([frame.data, frame.seq], () => this.hasLeft);
            }
            const before = this.confirmed;
            this.state = frame.data;
            this.confirmed = JSON.stringify(frame.data);
            // Ours have arrived up to this one, if it is one of them.
            const arrived = this.sent.indexOf(this.confirmed) + 1;
            this.sent.splice(0, arrived);
            // Set in place of a state that is no longer there.
            if (arrived === 0 && this.confirmed !== before)
                this.waiting = undefined;
        }
        else if (frame.op === 'member') {
            const { id, info } = frame;
            const known = this.members.find((member) => member.id === id);
            if (known && same(known.info, info))
                return;
            this.members = known
                ? this.members.map((member) => (member === known ? { id, info } : member))
                : [...this.members, { id, info }];
        }
        else {
            this.members = this.members.filter((member) => member.id !== frame.id);
        }
        this.changed();
    }
    /** How things are, the first time or after a lost connection. */
    enter(state, members) {
        const json = JSON.stringify(state);
        // Some of what we sent may have arrived before the connection was lost.
        const onlyOurs = json === this.confirmed || this.sent.includes(json);
        this.state = state;
        this.confirmed = json;
        this.members = members;
        // If we had, the first was the answer to a join from before we left and joined again. Then what we have sent since is
        // still on its way.
        if (!this.hasEntered) {
            this.hasEntered = true;
            this.waiting = onlyOurs ? (this.waiting ?? this.sent.at(-1)) : undefined;
            this.sent = [];
            // This may be how things were before we slept. Then `awake` does it.
            if (this.ready)
                this.sendWaiting();
        }
        this.changed();
    }
    changed() {
        this.absence.update(this.members);
        const { ready } = this;
        this.changeListeners.call([], () => this.hasLeft || this.ready !== ready);
    }
}
