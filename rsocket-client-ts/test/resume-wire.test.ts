/** Independent wire vectors for KEEPALIVE, RESUME and RESUME_OK. */
import {expect, it, vi} from "vitest";
import {RSocketClient} from "@/client/index.js";
import {clientOptions, connectClient, tick} from "./client-test-helpers.js";
import {FakeTransportConnection} from "./fake-transport.js";

it("echoes binary KEEPALIVE data and replays only the unacknowledged request after RESUME_OK", async () => {
    const first = new FakeTransportConnection();
    const client = await connectClient(first, "r");
    const event = vi.fn(), reply = vi.fn(), failure = vi.fn();
    const stream = client.requestStream({data: {topic: "events"}}).subscribe(event, failure);
    const request = client.requestResponse({data: {id: 42}}).subscribe(reply, failure);
    try {
        await tick();
        expect(first.sent).toHaveLength(3);
        const acknowledged = new Uint8Array(8);
        new DataView(acknowledged.buffer).setBigUint64(0, BigInt(first.sent[1]!.byteLength));
        const unacknowledged = first.sent[2]!;

        // Even ignored CANCEL, PAYLOAD and ERROR frames on an unknown stream count
        // towards the received position. No frame codec is shared with the peer.
        first.receive(Uint8Array.of(0, 0, 0, 99, 0x24, 0));
        first.receive(Uint8Array.of(0, 0, 0, 99, 0x28, 0x20, 0xfa));
        first.receive(Uint8Array.of(0, 0, 0, 99, 0x2c, 0, 0, 0, 2, 1, 0x41));
        const received = Uint8Array.of(0, 0, 0, 0, 0, 0, 0, 24);
        const data = Uint8Array.of(0, 255, 1, 255, 0, 3);
        first.receive(Uint8Array.of(0, 0, 0, 0, 0x0c, 0x80, ...acknowledged, ...data));
        await tick();
        expect(first.sent[3]).toEqual(Uint8Array.of(0, 0, 0, 0, 0x0c, 0, ...received, ...data));

        first.disconnect();
        await tick();
        const next = new FakeTransportConnection();
        const resuming = RSocketClient.resume(clientOptions(next, "r"), {client});
        await tick();
        expect(next.sent).toEqual([Uint8Array.of(
            0, 0, 0, 0, 0x34, 0, 0, 1, 0, 0, 0, 1, 0x72, ...received, ...acknowledged
        )]);
        next.receive(Uint8Array.of(0, 0, 0, 0, 0x38, 0, ...acknowledged));
        await resuming;
        expect(next.sent.slice(1)).toEqual([unacknowledged]);

        // Both outstanding interactions continue on their original stream IDs.
        next.receive(Uint8Array.of(0, 0, 0, 1, 0x28, 0x20, 0x31));
        next.receive(Uint8Array.of(0, 0, 0, 3, 0x28, 0x60, 0x7b, 0x7d));
        await tick();
        expect(failure).not.toHaveBeenCalled();
        expect(event).toHaveBeenCalledWith(expect.objectContaining({data: 1}));
        expect(reply).toHaveBeenCalledWith(expect.objectContaining({data: {}}));
    } finally {
        request.dispose();
        stream.dispose();
        client.close();
    }
});
