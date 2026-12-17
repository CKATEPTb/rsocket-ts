/** Position and memory-bound tests for the shared Resume replay buffer. */
import {FrameErrorCode, RequestNFrame} from "rsocket-frames-ts";
import {describe, expect, it} from "vitest";
import {RSocketReplayBuffer} from "@";

function entry(streamId: number): readonly [RequestNFrame, Uint8Array] {
    const frame = new RequestNFrame(streamId, 1);
    return [frame, frame.toUint8Array()];
}

describe("Core Resume replay buffer", () => {
    it("ignores stale acknowledgements and reclaims acknowledged bytes", () => {
        const [first, bytes] = entry(1);
        const buffer = new RSocketReplayBuffer({maxBytes: bytes.byteLength});
        const firstEnd = buffer.record(0n, first, bytes);
        buffer.acknowledge(firstEnd, firstEnd);
        const [second, secondBytes] = entry(3);
        const current = buffer.record(firstEnd, second, secondBytes);
        const replayed: Uint8Array[] = [];

        expect(() => buffer.acknowledge(0n, current)).not.toThrow();
        buffer.replayFrom(firstEnd, current, (_frame, value) => replayed.push(value));

        expect(replayed).toEqual([secondBytes]);
        expect(buffer.canReplayFrom(0n, current)).toBe(false);
        expect(buffer.canReplayFrom(firstEnd, current)).toBe(true);
        expect(buffer.canReplayFrom(current, current)).toBe(true);
    });

    it("rejects positions inside frames, impossible positions, and overflow", () => {
        const [frame, bytes] = entry(1);
        const buffer = new RSocketReplayBuffer({maxBytes: bytes.byteLength});
        const current = buffer.record(0n, frame, bytes);

        expect(buffer.canReplayFrom(1n, current)).toBe(false);
        expect(() => buffer.acknowledge(current + 1n, current)).toThrow("impossible");
        expect(() => buffer.record(current, frame, bytes)).toThrow("exceeded");
    });

    it("evicts only the oldest copies without acknowledging them or partially replaying a gap", () => {
        const buffer = new RSocketReplayBuffer();
        const block = new Uint8Array(64 * 1024);
        const limit = 8 * 1024 * 1024;
        const state = buffer as unknown as {retainedBytes: number; acknowledgedPosition: bigint};
        let current = 0n;
        for (let i = 0; i < 256; i++) current = buffer.record(current, undefined, block);

        expect(state.retainedBytes).toBe(limit);
        expect(state.acknowledgedPosition).toBe(0n);
        expect(buffer.firstAvailablePosition(current)).toBe(BigInt(limit));
        buffer.acknowledge(BigInt(block.byteLength), current);
        expect(state.acknowledgedPosition).toBe(BigInt(block.byteLength));
        expect(state.retainedBytes).toBe(limit);
        let emitted = 0;
        const replay = (from: bigint) => buffer.replayFrom(from, current, () => emitted++);
        expect(() => replay(0n)).toThrow(expect.objectContaining({
            code: FrameErrorCode.REJECTED_RESUME,
            streamId: 0,
            cause: expect.objectContaining({message: expect.stringContaining("no longer available")})
        }));
        expect(() => replay(BigInt(limit + 1))).toThrow("inside a frame");
        expect(emitted).toBe(0);
        replay(BigInt(limit));
        expect(emitted).toBe(128);
        buffer.acknowledge(current, current);
        expect(state.retainedBytes).toBe(0);
    });

    it("caps small frames across compaction and resumes retention after an oversized frame", () => {
        const buffer = new RSocketReplayBuffer({retainFrames: false});
        const bytes = new Uint8Array(6);
        let current = 0n;
        for (let i = 0; i < 40_000; i++) current = buffer.record(current, undefined, bytes);
        expect(buffer.firstAvailablePosition(current)).toBe(current - 16_384n * 6n);

        current = buffer.record(current, undefined, new Uint8Array(8 * 1024 * 1024 + 1));
        expect(buffer.firstAvailablePosition(current)).toBe(current);
        expect(buffer.canReplayFrom(current - 1n, current)).toBe(false);
        const end = buffer.record(current, undefined, bytes);
        expect(buffer.firstAvailablePosition(end)).toBe(current);
        expect(buffer.canReplayFrom(current, end)).toBe(true);
    });

    it("does not replay frames recorded reentrantly by the replay emitter", () => {
        const [first, firstBytes] = entry(1);
        const [second, secondBytes] = entry(3);
        const [third, thirdBytes] = entry(5);
        const buffer = new RSocketReplayBuffer();
        const firstEnd = buffer.record(0n, first, firstBytes);
        const current = buffer.record(firstEnd, second, secondBytes);
        let nextPosition = current;
        const replayed: Uint8Array[] = [];

        buffer.replayFrom(0n, current, (_frame, bytes) => {
            replayed.push(bytes);
            if (replayed.length === 1) nextPosition = buffer.record(current, third, thirdBytes);
        });

        expect(replayed).toEqual([firstBytes, secondBytes]);
        const later: Uint8Array[] = [];
        buffer.replayFrom(current, nextPosition, (_frame, bytes) => later.push(bytes));
        expect(later).toEqual([thirdBytes]);
    });

    it("finishes an active replay if a reentrant write evicts the remaining entries", () => {
        const buffer = new RSocketReplayBuffer();
        const first = buffer.record(0n, undefined, Uint8Array.of(1));
        const end = buffer.record(first, undefined, Uint8Array.of(2));
        const replayed: number[] = [];

        buffer.replayFrom(0n, end, (_frame, bytes) => {
            replayed.push(...bytes);
            if (replayed.length === 1) buffer.record(end, undefined, new Uint8Array(8 * 1024 * 1024));
        });

        expect(replayed).toEqual([1, 2]);
    });

    it("can omit decoded frame references while retaining bytes", () => {
        const [frame, bytes] = entry(1);
        const buffer = new RSocketReplayBuffer({retainFrames: false});
        const current = buffer.record(0n, frame, bytes);
        const frames: unknown[] = [];

        buffer.replayFrom(0n, current, (value) => frames.push(value));

        expect(frames).toEqual([undefined]);
    });
});
