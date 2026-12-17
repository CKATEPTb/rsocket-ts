/** Low-churn endpoint inactivity tracking shared by client and server sessions. */

/** Browser/worker timer id or the host runtime's native timeout handle. */
export type RSocketTimerHandle = number | ReturnType<typeof setTimeout>;

/** Timer operations scoped to one transport and its protocol session. */
export interface RSocketTransportClock {
    /** Schedules a single callback after a delay in milliseconds. */
    setTimeout(callback: () => void, delayMs: number): RSocketTimerHandle;
    /** Cancels a timeout created by this clock. */
    clearTimeout(handle: RSocketTimerHandle): void;
    /** Schedules a recurring callback at the specified interval in milliseconds. */
    setInterval(callback: () => void, intervalMs: number): RSocketTimerHandle;
    /** Cancels an interval created by this clock. */
    clearInterval(handle: RSocketTimerHandle): void;
}

/**
 * Prevents a Node.js timeout from keeping the process alive while remaining a
 * no-op for browser timeout handles.
 */
export function unrefTimer(timer: RSocketTimerHandle): void {
    (timer as RSocketTimerHandle & {unref?: () => void}).unref?.();
}

/** One reschedulable timeout that expires after a full interval without activity. */
export class RSocketInactivityTimer {
    private lastActivityAt = Date.now();
    private timer: RSocketTimerHandle | undefined;

    /** Uses the host timers unless a session supplies its own scheduler. */
    constructor(private readonly clock: RSocketTransportClock = globalThis) {}

    /** Records peer activity without allocating or rescheduling a timer. */
    touch(now = Date.now()): void {
        this.lastActivityAt = now;
    }

    /** Returns whether the peer remains inside the configured lifetime. */
    isAlive(lifetimeMs: number, now = Date.now()): boolean {
        return this.elapsed(now) < lifetimeMs;
    }

    /** Starts an accurate inactivity deadline and replaces any previous one. */
    start(lifetimeMs: number, expire: () => void): void {
        this.stop();
        const schedule = (delay: number): void => {
            this.timer = this.clock.setTimeout(() => {
                this.timer = undefined;
                const remaining = lifetimeMs - this.elapsed(Date.now());
                if (remaining > 0) schedule(remaining);
                else expire();
            }, delay);
            unrefTimer(this.timer);
        };
        schedule(lifetimeMs);
    }

    /** Cancels the active inactivity deadline. */
    stop(): void {
        if (this.timer !== undefined) this.clock.clearTimeout(this.timer);
        this.timer = undefined;
    }

    /** Treats a backwards wall-clock adjustment as fresh activity for one bounded interval. */
    private elapsed(now: number): number {
        if (now >= this.lastActivityAt) return now - this.lastActivityAt;
        this.lastActivityAt = now;
        return 0;
    }
}
