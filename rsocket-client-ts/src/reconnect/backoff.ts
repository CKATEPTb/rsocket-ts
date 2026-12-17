/** Transport-neutral reconnect backoff calculation. */
import type {RSocketReconnectTiming} from "@/reconnect/options.js";

/** Delay used after the immediate first reconnect attempt. */
const MIN_RECONNECT_DELAY_MS = 3_000;
/** Upper bound for repeated reconnect attempts. */
const MAX_RECONNECT_DELAY_MS = 10_000;
/** Exponential growth applied between repeated reconnect attempts. */
const RECONNECT_DELAY_GROWTH = 1.3;

/** Calculates the delay before a reconnect attempt. */
export function reconnectDelay(attempt: number, timing: RSocketReconnectTiming = {}): number {
    const minimum = timing.minDelayMs ?? MIN_RECONNECT_DELAY_MS;
    const delay = attempt <= 1 ? timing.initialDelayMs ?? 0 : minimum === 0 ? 0 : Math.min(
        timing.maxDelayMs ?? MAX_RECONNECT_DELAY_MS,
        minimum * (timing.growFactor ?? RECONNECT_DELAY_GROWTH) ** (attempt - 2)
    );
    const spread = delay * (timing.jitter ?? 0);
    if (spread === 0) return Math.round(delay);
    return Math.min(0x7fffffff, Math.round(delay + (Math.random() * 2 - 1) * spread));
}
