import { BaseClient } from "./base.js";
const MAX_TOPICS = 100;
/**
 * A bridge without a server, for tests and stories: clients of the same hub get each other's messages, as clients of
 * a real bridge do.
 */
export class MemoryHub {
    connections = new Set();
    lastSeq = new Map();
    createClient() {
        const client = new MemoryClient((frame) => this.handle(connection, frame), () => this.connections.delete(connection));
        const connection = {
            topics: new Set(),
            deliver: (frame) => client.deliver(frame),
        };
        this.connections.add(connection);
        return client;
    }
    /** What the bridge does with a frame. */
    handle(sender, text) {
        const { op, topic, data, echo } = JSON.parse(text);
        const refuse = (message) => sender.deliver({ op: 'error', message });
        if (op === 'publish' && data === undefined)
            return refuse('Malformed message');
        if (topic.trim() === '' || topic.length > 256)
            return refuse('Invalid topic');
        if (op === 'subscribe') {
            if (sender.topics.size >= MAX_TOPICS)
                return refuse('Too many topics');
            sender.topics.add(topic);
        }
        else if (op === 'unsubscribe') {
            sender.topics.delete(topic);
        }
        else {
            const seq = (this.lastSeq.get(topic) ?? 0) + 1;
            this.lastSeq.set(topic, seq);
            const message = JSON.stringify({ op: 'message', topic, seq, data });
            for (const connection of this.connections) {
                if (!connection.topics.has(topic) || (connection === sender && echo === false))
                    continue;
                queueMicrotask(() => connection.deliver(JSON.parse(message)));
            }
        }
    }
}
class MemoryClient extends BaseClient {
    transmit;
    leave;
    constructor(transmit, leave) {
        super('open');
        this.transmit = transmit;
        this.leave = leave;
    }
    close() {
        this.leave();
        this.setStatus('closed');
    }
    deliver(frame) {
        if (this.status === 'open')
            this.receive(frame);
    }
    send(frame) {
        if (this.status !== 'open')
            return false;
        this.transmit(frame);
        return true;
    }
}
