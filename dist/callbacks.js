/** Callbacks that may add or remove others while they are being called, or throw. */
export class Callbacks {
    entries = new Set();
    get size() {
        return this.entries.size;
    }
    /**
     * The returned function takes back this call, even if the same callback was also given in another. It returns whether
     * there was still something to take back.
     */
    add(callback) {
        const entry = { callback };
        this.entries.add(entry);
        return () => this.entries.delete(entry);
    }
    /** Stops when what it is about `isOver`, which one of the callbacks may have caused. */
    call(args, isOver) {
        for (const entry of [...this.entries]) {
            if (isOver())
                return;
            if (!this.entries.has(entry))
                continue;
            try {
                entry.callback(...args);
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
