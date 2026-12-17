/** Transport deadlines and responder shutdown with live subscriptions. */
import {describe, expect, it, vi} from "vitest";
import {ErrorFrame, FrameErrorCode, FrameType, ResumeOkFrame, WellKnownMimeType} from "rsocket-frames-ts";
import {RSocketConnectionError, type RSocketTransportClock} from "rsocket-core-ts";
import {RSocket} from "@";
import {RSocketClient} from "@/client/session.js";
import {capturedFrame, clientOptions, dataMimeType, metadataMimeType, tick} from "./client-test-helpers.js";
import {FakeTransportConnection} from "./fake-transport.js";
import {FakeWebSocket} from "./websocket-fake.js";

/** Simulates a worker scheduling timers independently of the host event loop. */
class TestClock implements RSocketTransportClock {
    private sequence = 0;
    readonly timeouts = new Map<number, {callback: () => void; delay: number}>();
    readonly intervals = new Map<number, {callback: () => void; delay: number}>();

    setTimeout(callback: () => void, delay: number): number {
        this.timeouts.set(++this.sequence, {callback, delay});
        return this.sequence;
    }

    clearTimeout(id: number): void {
        this.timeouts.delete(id);
    }

    setInterval(callback: () => void, delay: number): number {
        this.intervals.set(++this.sequence, {callback, delay});
        return this.sequence;
    }

    clearInterval(id: number): void {
        this.intervals.delete(id);
    }

    expire(delay: number): void {
        for (const [id, task] of this.timeouts) {
            if (task.delay !== delay) continue;
            this.clearTimeout(id);
            task.callback();
            return;
        }
        throw new Error(`No pending timeout for ${delay}ms`);
    }
}

describe("RSocket session lifecycle", () => {
    it("cancels the first pending connection and its requests without retiring the facade", async () => {
        const first = new FakeWebSocket();
        const second = new FakeWebSocket();
        const factory = vi.fn(() => second).mockReturnValueOnce(first);
        const client = new RSocket({transport: {type: "websocket", url: "ws://localhost", factory}, reconnect: true});
        const opening = client.connect().block();
        const request = client.requestResponse({id: 1}).block();
        client.disconnect(1000, "Signed out");
        await expect(opening).rejects.toThrow("Signed out");
        await expect(request).rejects.toThrow("Signed out");
        expect(first.listenerCount("open")).toBe(0);
        expect(factory).toHaveBeenCalledOnce();
        const replacement = client.connect().block();
        second.open();
        await replacement;
        expect(second.sent).toHaveLength(1);
        expect(first.sent).toHaveLength(0);
        client.disconnect();
    });

    it("retires queued commands if logout races with readiness and the facade reconnects", async () => {
        const first = new FakeWebSocket();
        const second = new FakeWebSocket();
        const factory = vi.fn(() => second).mockReturnValueOnce(first);
        const client = new RSocket({
            transport: {type: "websocket", url: "ws://localhost", factory},
            events: {connected: () => {
                if (factory.mock.calls.length === 1) queueMicrotask(() => {
                    client.disconnect();
                    client.connect().subscribe();
                    second.open();
                });
            }}
        });
        const write = client.requestResponse({id: 1}).block();
        const watch = client.requestStream({id: 2}).collectList().block();
        first.open();
        const results = await Promise.allSettled([write, watch]);
        for (const result of results) {
            expect(result).toMatchObject({status: "rejected", reason: expect.any(RSocketConnectionError)});
        }
        await tick();
        expect(first.sent.map(bytes => capturedFrame(bytes).type)).toEqual([FrameType.SETUP, FrameType.ERROR]);
        expect(second.sent.map(bytes => capturedFrame(bytes).type)).toEqual([FrameType.SETUP]);
        client.disconnect();
    });

    it.each([FrameErrorCode.INVALID_SETUP, FrameErrorCode.UNSUPPORTED_SETUP, FrameErrorCode.REJECTED_SETUP])(
        "preserves terminal SETUP code %i without automatic retries", async code => {
            const socket = new FakeWebSocket();
            const factory = vi.fn(() => socket);
            const closed = vi.fn();
            const client = new RSocket({
                transport: {type: "websocket", url: "ws://localhost", factory},
                reconnect: {resume: {ttl: 60_000}},
                events: {closed}
            });
            socket.onSend = () => socket.serverSend(new ErrorFrame(
                0, code, WellKnownMimeType.TEXT_PLAIN.toPayload("Setup rejected")
            ));
            const opening = client.connect().block();
            socket.open();
            await expect(opening).rejects.toMatchObject({code, message: "Setup rejected"});
            expect(closed).toHaveBeenCalledWith(expect.objectContaining({willReconnect: false}));
            expect(factory).toHaveBeenCalledOnce();
            client.disconnect();
        }
    );

    it("reconnects immediately, respects positive delays and cancels pending retries", async () => {
        const clock = new TestClock();
        const sockets: FakeWebSocket[] = [];
        const client = new RSocket({
            transport: {type: "websocket", url: "ws://localhost", factory: () => {
                const socket = new FakeWebSocket();
                sockets.push(socket);
                return socket;
            }},
            transportClock: clock,
            reconnect: {minDelayMs: 100, maxAttempts: 2}
        });
        const opening = client.connect().block();
        sockets[0]!.open();
        await opening;
        sockets[0]!.close(1006);
        await tick();
        expect(sockets).toHaveLength(2);
        clock.expire(4_000);
        await tick();
        expect([...clock.timeouts.values()]).toMatchObject([{delay: 100}]);
        client.disconnect();
        expect(clock.timeouts.size).toBe(0);
        expect(sockets).toHaveLength(2);
    });

    it("uses the supplied clock for physical open, keepalive and lifetime, then clears both timers", async () => {
        const clock = new TestClock();
        const socket = new FakeWebSocket();
        const client = new RSocket({
            transport: {type: "websocket", url: "ws://localhost", factory: () => socket},
            transportClock: clock,
            setup: {keepAlive: 500, lifetime: 1_500}
        });
        const ready = client.connect().block();
        expect([...clock.timeouts.values()]).toMatchObject([{delay: 4_000}]);
        socket.open();
        const connected = await ready;
        expect([...clock.timeouts.values()]).toMatchObject([{delay: 1_500}]);
        expect([...clock.intervals.values()]).toMatchObject([{delay: 500}]);
        for (const task of clock.intervals.values()) task.callback();
        expect(socket.decodeSent(1, metadataMimeType, dataMimeType).type).toBe(FrameType.KEEPALIVE);
        connected?.disconnect();
        expect(clock.timeouts.size).toBe(0);
        expect(clock.intervals.size).toBe(0);
    });

    it("expires requests and the RESUME_OK handshake on the session clock", async () => {
        const clock = new TestClock();
        const first = new FakeTransportConnection();
        const client = await RSocketClient.connect({...clientOptions(first, "one"), transportClock: clock});
        const request = client.requestResponse({data: {id: 1}}, {timeout: 31}).block();
        clock.expire(31);
        await expect(request).rejects.toThrow("request-response timed out");
        expect(capturedFrame(first.sent.at(-1)).type).toBe(FrameType.CANCEL);
        first.disconnect();
        await tick();
        expect(clock.timeouts.size).toBe(0);
        expect(clock.intervals.size).toBe(0);

        const next = new FakeTransportConnection();
        const attempt = RSocketClient.resume({...clientOptions(next, "one"), transportClock: clock}, {client});
        await tick();
        expect(capturedFrame(next.sent[0]).type).toBe(FrameType.RESUME);
        clock.expire(4_000);
        await expect(attempt).rejects.toThrow("resume timed out");
        expect(client.isSuspended).toBe(true);
        expect(clock.timeouts.size).toBe(0);
        client.close();
    });

    it("never reuses a session rejected by the responder, even without the reconnect coordinator", async () => {
        const first = new FakeTransportConnection();
        const client = await RSocketClient.connect(clientOptions(first, "one"));
        const write = client.requestResponse({data: {id: 1}}).block().catch(error => error);
        first.disconnect();
        await tick();
        const second = new FakeTransportConnection();
        const attempt = RSocketClient.resume(clientOptions(second, "one"), {client});
        await tick();
        second.receive(new ErrorFrame(
            0, FrameErrorCode.REJECTED_RESUME, WellKnownMimeType.TEXT_PLAIN.toPayload("expired")
        ).toUint8Array());
        await expect(attempt).rejects.toMatchObject({code: FrameErrorCode.REJECTED_RESUME});
        expect(client.isSuspended).toBe(false);
        expect(await write).toMatchObject({code: FrameErrorCode.REJECTED_RESUME});
        expect(second.sent).toHaveLength(1);
        const third = new FakeTransportConnection();
        await expect(RSocketClient.resume(clientOptions(third, "one"), {client})).rejects.toThrow("suspended");
        expect(third.sent).toHaveLength(0);
    });

    it.each([1n, 1_000_000n])("closes with CONNECTION_ERROR before replay at invalid position %s", async position => {
        const first = new FakeTransportConnection();
        const client = await RSocketClient.connect(clientOptions(first, "one"));
        await client.fireAndForget({data: 1}).block();
        first.disconnect();
        await tick();
        const second = new FakeTransportConnection();
        const attempt = RSocketClient.resume(clientOptions(second, "one"), {client});
        await tick();
        second.receive(new ResumeOkFrame(position).toUint8Array());
        await expect(attempt).rejects.toThrow(/inside a frame|impossible client position/);
        expect(second.sent.map(bytes => capturedFrame(bytes).type)).toEqual([FrameType.RESUME, FrameType.ERROR]);
        expect(capturedFrame(second.sent[1])).toMatchObject({header: {streamId: 0}, code: FrameErrorCode.CONNECTION_ERROR});
        expect(client.isSuspended).toBe(false);
        expect(second.isOpen).toBe(false);
    });

    it("expires a retained session during reconnect and clears its pending deadlines on disconnect", async () => {
        const clock = new TestClock();
        const first = new FakeWebSocket();
        const second = new FakeWebSocket();
        const client = new RSocket({
            transport: {type: "websocket", url: "ws://localhost", factory: vi.fn(() => second).mockReturnValueOnce(first)},
            transportClock: clock,
            reconnect: {resume: {ttl: 2_000}},
            setup: {mimetype: {data: dataMimeType, metadata: metadataMimeType}}
        });
        const ready = client.connect().block();
        first.open();
        const connected = await ready;
        const response = client.requestResponse({id: 1}).block();
        first.close(1006, "network lost");
        await tick();
        clock.expire(2_000);
        await expect(response).rejects.toThrow("Resume TTL expired");
        connected?.disconnect();
        await tick();
        expect(clock.timeouts.size).toBe(0);
        expect(clock.intervals.size).toBe(0);
    });

    it("can terminate eternal subscriptions and fail in-flight requests on CONNECTION_CLOSE", async () => {
        const socket = new FakeWebSocket();
        const client = new RSocket({
            transport: {type: "websocket", url: "ws://localhost", factory: () => socket},
            connectionClose: "terminate",
            setup: {mimetype: {data: dataMimeType, metadata: metadataMimeType}}
        });
        const ready = client.connect().block();
        socket.open();
        await ready;
        const failed = vi.fn();
        client.requestStream({watch: true}).subscribe(() => {}, failed);
        const write = client.requestResponse({send: true}).block();
        expect(socket.sent).toHaveLength(3);
        socket.serverSend(new ErrorFrame(
            0, FrameErrorCode.CONNECTION_CLOSE, WellKnownMimeType.TEXT_PLAIN.toPayload("stopping")
        ));
        await expect(write).rejects.toBeInstanceOf(RSocketConnectionError);
        await expect(write).rejects.toMatchObject({
            code: FrameErrorCode.CONNECTION_CLOSE,
            streamId: 0,
            cause: {message: "stopping"}
        });
        expect(failed).toHaveBeenCalledOnce();
        await expect(write).rejects.toBe(failed.mock.calls[0]?.[0]);
        expect(socket.closeCode).toBe(1000);
    });
});
