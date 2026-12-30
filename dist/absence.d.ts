/** Which of the members that a game expects have been missing for too long. */
export declare class Absence {
    private readonly isReady;
    private readonly catchUp;
    private readonly onGone;
    /** Another set at every change, for those who compare. */
    gone: ReadonlySet<string>;
    private expected;
    private patience;
    /** For everyone who is missing, also after the time was up. */
    private readonly waits;
    constructor(isReady: () => boolean, catchUp: (then: () => void) => void, onGone: () => void);
    expect(ids: Iterable<string>, patience: number): void;
    /** While we can't know who is there, nobody counts as missing, so after that every wait starts over. */
    update(members: readonly {
        id: string;
    }[]): void;
    private stop;
    /** One timer for all of them, so that the game hears of them once: after a restart that can be many. */
    private wait;
}
