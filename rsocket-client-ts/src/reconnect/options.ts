/** Normalized reconnect configuration. */
import type {RSocketResumePolicyInput} from "@/resume/options.js";

/** Internal reconnect policy resolved from the public switch. */
export interface RSocketReconnectOptions extends RSocketReconnectTiming {
    /** Whether automatic reconnect attempts are enabled. */
    readonly enabled: boolean;
}

/** Uptime required before a successful reconnect resets the attempt counter. */
export const RECONNECT_MIN_UPTIME_MS = 5_000;

/** Nested reconnect options accepted by `new RSocket(...)`. */
export interface RSocketReconnectPolicyInput extends RSocketReconnectTiming {
    /** Enables protocol Resume for the given backend state lifetime. */
    readonly resume?: RSocketResumePolicyInput | false;
}

/** Reconnect backoff and the minimum healthy uptime that resets it. */
export interface RSocketReconnectTiming {
    /** Delay before the first retry, in milliseconds. Defaults to zero. */
    readonly initialDelayMs?: number;
    /** Delay before the second retry, in milliseconds. Defaults to 3000. */
    readonly minDelayMs?: number;
    /** Upper bound for exponential backoff before jitter. Defaults to 10000 ms. */
    readonly maxDelayMs?: number;
    /** Multiplier applied to subsequent retries. Defaults to 1.3. */
    readonly growFactor?: number;
    /** Random spread on either side of the delay, from zero to one. */
    readonly jitter?: number;
    /** Healthy connection time before resetting backoff. Defaults to 5000 ms. */
    readonly minUptimeMs?: number;
    /** Retry limit per outage. A resumable session may still retry until its TTL. Defaults to unlimited. */
    readonly maxAttempts?: number;
}

/** Public reconnect options accepted by `new RSocket(...)`. */
export interface RSocketReconnectOptionInput {
    /** Resume settings object or a boolean reconnect switch. */
    readonly reconnect?: boolean | RSocketReconnectPolicyInput;
}

/** Shared immutable policies avoid one allocation per socket. */
const ENABLED_RECONNECT: RSocketReconnectOptions = Object.freeze({enabled: true});
const DISABLED_RECONNECT: RSocketReconnectOptions = Object.freeze({enabled: false});

/** Enables reconnect only when the client explicitly requests it. */
export function normalizeReconnectOptions(input: RSocketReconnectOptionInput): RSocketReconnectOptions {
    const policy = input.reconnect;
    if (typeof policy !== "object") return policy === true ? ENABLED_RECONNECT : DISABLED_RECONNECT;
    const {resume: _, ...timing} = policy;
    for (const key of ["initialDelayMs", "minDelayMs", "maxDelayMs", "minUptimeMs"] as const) {
        const delay = timing[key];
        if (delay !== undefined && (!Number.isInteger(delay) || delay < 0 || delay > 0x7fffffff)) {
            throw new RangeError(`RSocket reconnect.${key} must be a non-negative timer delay`);
        }
    }
    const {maxAttempts, growFactor, jitter} = timing;
    if (maxAttempts !== undefined && maxAttempts !== Infinity && (!Number.isSafeInteger(maxAttempts) || maxAttempts < 0)) {
        throw new RangeError("RSocket reconnect.maxAttempts must be a non-negative integer or Infinity");
    }
    if (growFactor !== undefined && (!Number.isFinite(growFactor) || growFactor < 1)) {
        throw new RangeError("RSocket reconnect.growFactor must be finite and at least one");
    }
    if (jitter !== undefined && !(jitter >= 0 && jitter <= 1)) {
        throw new RangeError("RSocket reconnect.jitter must be between zero and one");
    }
    return {...timing, enabled: true};
}
