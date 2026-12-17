/** RSocket ERROR[CONNECTION_CLOSE] requires active requests to end before transport close. */
import {describe, expect, it, vi} from "vitest";
import {ErrorFrame, FrameErrorCode, FrameType} from "rsocket-frames-ts";
import {RSocketClient} from "@/client/session.js";
import {capturedFrame, clientOptions, connectClient, tick} from "./client-test-helpers.js";
import {FakeTransportConnection} from "./fake-transport.js";

const close = new ErrorFrame(0, FrameErrorCode.CONNECTION_CLOSE).toUint8Array();

function sent(transport: FakeTransportConnection) {
    return transport.sent.map(bytes => {
        const frame = capturedFrame(bytes);
        return [frame.type, frame.header.streamId];
    });
}

describe("responder connection shutdown", () => {
    it("cancels every active request on the wire and releases unopened channels locally", async () => {
        const transport = new FakeTransportConnection();
        const client = await RSocketClient.connect({...clientOptions(transport, "resume"), connectionClose: "terminate"});
        const failed = vi.fn();
        const released = vi.fn(async () => ({done: true as const, value: undefined}));
        client.requestChannel({
            [Symbol.asyncIterator]: () => ({
                next: () => new Promise<IteratorResult<{data: number}>>(() => {}),
                return: released
            })
        }).subscribe(() => {}, failed);
        client.requestResponse({data: 1}).subscribe(() => {}, failed);
        client.requestStream({data: 2}).subscribe(() => {}, failed);
        client.requestChannel([{data: 3}]).subscribe(() => {}, failed);
        transport.receive(close);
        await tick();
        expect(sent(transport)).toEqual([
            [FrameType.SETUP, 0],
            [FrameType.REQUEST_RESPONSE, 1],
            [FrameType.REQUEST_STREAM, 3],
            [FrameType.REQUEST_CHANNEL, 5],
            [FrameType.CANCEL, 1],
            [FrameType.CANCEL, 3],
            [FrameType.CANCEL, 5]
        ]);
        expect(released).toHaveBeenCalledOnce();
        expect(failed).toHaveBeenCalledTimes(4);
        expect(transport.isOpen).toBe(false);
        expect(client.isSuspended).toBe(false);
    });

    it("finishes draining after the last request-response is disposed", async () => {
        const transport = new FakeTransportConnection();
        const client = await connectClient(transport);
        const request = client.requestResponse({data: 1}).subscribe();
        transport.receive(close);
        await tick();
        expect(transport.isOpen).toBe(true);
        request.dispose();
        expect(sent(transport).slice(2)).toEqual([[FrameType.CANCEL, 1]]);
        expect(transport.isOpen).toBe(false);
    });

    it("does not repeat CANCEL if diagnostics dispose the same subscription during shutdown", async () => {
        const transport = new FakeTransportConnection();
        const client = await RSocketClient.connect({
            ...clientOptions(transport),
            connectionClose: "terminate",
            activityListener: ({direction, frame}) => {
                if (direction === "send" && frame.type === FrameType.CANCEL) subscription.dispose();
            }
        });
        const subscription = client.requestStream({data: 1}).subscribe();
        transport.receive(close);
        await tick();
        expect(sent(transport).slice(2)).toEqual([[FrameType.CANCEL, 1]]);
        expect(transport.isOpen).toBe(false);
    });

    it("does not suspend a closing session if writing CANCEL fails", async () => {
        const transport = new FakeTransportConnection();
        const client = await RSocketClient.connect({...clientOptions(transport, "resume"), connectionClose: "terminate"});
        const failed = vi.fn();
        client.requestStream({data: 1}).subscribe(() => {}, failed);
        client.requestStream({data: 2}).subscribe(() => {}, failed);
        transport.write = () => { throw new Error("transport lost"); };
        transport.receive(close);
        await tick();
        expect(transport.isOpen).toBe(false);
        expect(client.isSuspended).toBe(false);
        expect(failed).toHaveBeenCalledTimes(2);
        expect(failed.mock.calls[0]?.[0]).toMatchObject({code: FrameErrorCode.CONNECTION_CLOSE});
        expect(failed.mock.calls[1]?.[0]).toBe(failed.mock.calls[0]?.[0]);
    });

    it("sends CANCEL before closing when the last request-response times out during drain", async () => {
        const transport = new FakeTransportConnection();
        const client = await connectClient(transport);
        const request = client.requestResponse({data: 1}, {timeout: 10}).block();
        transport.receive(close);
        await expect(request).rejects.toThrow("timed out");
        expect(sent(transport).slice(2)).toEqual([[FrameType.CANCEL, 1]]);
        expect(transport.isOpen).toBe(false);
    });

    it("permits immediate termination on CONNECTION_ERROR", async () => {
        const transport = new FakeTransportConnection();
        const client = await connectClient(transport, "resume");
        const request = client.requestResponse({data: 1}).block();
        transport.receive(new ErrorFrame(0, FrameErrorCode.CONNECTION_ERROR).toUint8Array());
        await expect(request).rejects.toMatchObject({code: FrameErrorCode.CONNECTION_ERROR});
        expect(transport.sent).toHaveLength(2);
        expect(transport.isOpen).toBe(false);
        expect(client.isSuspended).toBe(false);
    });
});
