import { Callbacks } from './callbacks.js';
import { isName, TOO_MUCH_STATE } from './protocol.js';
import { ClientRoom, toMember } from './room.js';
/** Messages kept while disconnected. Beyond that the oldest are dropped. */
const MAX_KEPT = 100;
/** What a client of the bridge does, however its frames get there. */
export class BaseClient {
    status;
    handlers = new Map();
    rooms = new Map();
    statusListeners = new Callbacks();
    /** What waits for a connection, or for a sign that the one we have works. */
    queue = [];
    constructor(status) {
        this.status = status;
    }
    /** Whether nothing speaks against the connection, as far as we know. */
    isTrusted() {
        return this.isAwake();
    }
    close() {
        // The connection may well work, even if we aren't sure.
        this.sendQueue();
        for (const room of this.rooms.values())
            room.leave();
        this.queue = [];
        this.disconnect();
        this.setStatus('closed');
    }
    /** The returned function takes back this call, even if the same handler was also given in another. */
    subscribe(topic, handler) {
        if (this.rooms.has(topic))
            throw new Error('This topic is joined: use its room');
        const handlers = this.handlers.get(topic) ?? new Callbacks();
        this.handlers.set(topic, handlers);
        const remove = handlers.add(handler);
        if (handlers.size === 1)
            this.send({ op: 'subscribe', topic });
        return () => {
            if (!remove() || handlers.size > 0)
                return;
            this.handlers.delete(topic);
            this.send({ op: 'unsubscribe', topic });
        };
    }
    publish(topic, data, options = {}) {
        return this.send({ op: 'publish', topic, data, echo: options.echo }, options.volatile ? 'drop' : 'keep');
    }
    join(topic, member) {
        if (this.rooms.has(topic))
            throw new Error('This topic is already joined');
        if (this.handlers.has(topic))
            throw new Error('This topic is already subscribed to');
        if (!isName(topic)) {
            throw new Error('Invalid topic: it is blank, over 256 characters or no valid text');
        }
        const client = {
            send: (frame) => this.send(frame),
            publish: (...message) => this.publish(...message),
            isAwake: () => this.isAwake(),
            catchUp: (then) => this.catchUp(then),
            forget: () => this.rooms.delete(topic),
        };
        const room = new ClientRoom(topic, toMember(member.id, member.info), client);
        this.rooms.set(topic, room);
        return room;
    }
    onStatus(listener) {
        const remove = this.statusListeners.add(listener);
        return () => void remove();
    }
    /**
     * Returns whether the frame was sent now. On a connection that may be dead, a message waits until we know. What comes
     * after it waits too, to stay in order, except for what we would rather `drop`.
     */
    send(frame, otherwise = 'repeat') {
        if (this.status === 'closed')
            return false;
        // JSON right away: the caller may change the data before it is delivered.
        const text = JSON.stringify(frame);
        const isKept = otherwise === 'keep';
        const hasToWait = this.status === 'open' &&
            otherwise !== 'drop' &&
            (this.queue.length > 0 || (isKept && !this.isTrusted()));
        if (!hasToWait && this.transmit(text))
            return true;
        if (hasToWait || isKept)
            this.queue.push({ text, isKept });
        if (this.status !== 'open' && this.queue.length > MAX_KEPT)
            this.queue.shift();
        return false;
    }
    /** There is a connection, the first or a new one. */
    connected() {
        for (const topic of this.handlers.keys())
            this.send({ op: 'subscribe', topic });
        for (const room of this.rooms.values())
            room.join();
        this.sendQueue();
        this.setStatus('open');
    }
    /** Sends what waits, as far as there is a connection. */
    sendQueue() {
        while (this.queue[0] && this.transmit(this.queue[0].text))
            this.queue.shift();
    }
    disconnected() {
        this.queue = this.queue.filter(({ isKept }) => isKept).slice(-MAX_KEPT);
        this.setStatus('connecting');
    }
    /** We have slept: others may have come and gone. Until `awake`, `isAwake()` is false. */
    asleep() {
        for (const room of this.rooms.values())
            room.asleep();
    }
    /** What happened in our sleep has arrived. */
    awake() {
        for (const room of this.rooms.values())
            room.awake();
    }
    /** The bridge has refused something that may have been a state. It doesn't say what. */
    refusedState(reason) {
        for (const room of this.rooms.values())
            room.giveUpSent(reason);
    }
    receive(frame) {
        if (frame.op === 'error') {
            if (frame.message === TOO_MUCH_STATE) {
                // A bridge from before 1.2.0 doesn't say which topic it was.
                if (frame.topic === undefined)
                    this.refusedState('full');
                else
                    this.rooms.get(frame.topic)?.giveUpFirst('full');
            }
            return this.warn(frame.message);
        }
        if (!('topic' in frame))
            return;
        const room = this.rooms.get(frame.topic);
        if (room)
            return room.receive(frame);
        if (frame.op !== 'message')
            return;
        const isOver = () => this.status === 'closed';
        this.handlers.get(frame.topic)?.call([frame.data, frame.seq], isOver);
    }
    setStatus(status) {
        if (this.status === status)
            return;
        this.status = status;
        if (status === 'connecting') {
            for (const room of this.rooms.values())
                room.disconnected();
        }
        this.statusListeners.call([status], () => this.status !== status);
    }
    warn(message) {
        console.warn(`[event-bridge] ${message}`);
    }
}
