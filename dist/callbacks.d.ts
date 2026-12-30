/** Callbacks that may add or remove others while they are being called, or throw. */
export declare class Callbacks<Args extends unknown[]> {
    private readonly entries;
    get size(): number;
    /**
     * The returned function takes back this call, even if the same callback was also given in another. It returns whether
     * there was still something to take back.
     */
    add(callback: (...args: Args) => void): () => boolean;
    /** Stops when what it is about `isOver`, which one of the callbacks may have caused. */
    call(args: Args, isOver: () => boolean): void;
}
