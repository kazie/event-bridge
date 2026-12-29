/** What a client of the bridge does, however its frames get there. */
export class BaseClient {
    status;
    handlers = new Map();
    statusListeners = new Set();
    constructor(status) {
        this.status = status;
    }
    /** The returned function takes back this call, even if the same handler was also given in another. */
    subscribe(topic, handler) {
        const entry = { callback: handler };
        const entries = this.handlers.get(topic) ?? new Set();
        this.handlers.set(topic, entries.add(entry));
        if (entries.size === 1)
            this.tell('subscribe', topic);
        return () => {
            if (!entries.delete(entry) || entries.size > 0)
                return;
            this.handlers.delete(topic);
            this.tell('unsubscribe', topic);
        };
    }
    publish(topic, data, options = {}) {
        // JSON right away: the caller may change `data` before it is delivered.
        const frame = JSON.stringify({ op: 'publish', topic, data, echo: options.echo });
        return this.send(frame, !options.volatile);
    }
    onStatus(listener) {
        const entry = { callback: listener };
        this.statusListeners.add(entry);
        return () => void this.statusListeners.delete(entry);
    }
    subscribeAgain() {
        for (const topic of this.handlers.keys())
            this.tell('subscribe', topic);
    }
    /** Needs no queue: while disconnected this does nothing, and `subscribeAgain` catches up. */
    tell(op, topic) {
        this.send(JSON.stringify({ op, topic }));
    }
    receive(frame) {
        if (frame.op === 'error')
            this.warn(frame.message);
        if (frame.op !== 'message')
            return;
        const entries = this.handlers.get(frame.topic);
        if (entries)
            this.callEach(entries, (handler) => handler(frame.data, frame.seq));
    }
    setStatus(status) {
        if (this.status === status)
            return;
        this.status = status;
        this.callEach(this.statusListeners, (listener) => listener(status));
    }
    warn(message) {
        console.warn(`[event-bridge] ${message}`);
    }
    /** Each callback may add or remove others, close the client, or throw. */
    callEach(entries, call) {
        const { status } = this;
        for (const entry of [...entries]) {
            if (this.status !== status)
                return;
            if (!entries.has(entry))
                continue;
            try {
                call(entry.callback);
            }
            catch (error) {
                // Reported as uncaught, but without keeping the others from being called.
                queueMicrotask(() => {
                    throw error;
                });
            }
        }
    }
}
