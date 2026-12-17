/** A transport write may synchronously run callbacks that cancel another stream. */
import {expect, it} from "vitest";
import type {Subscription} from "reactor-core-ts";
import {FrameType, PayloadFlag, RequestNFrame, ResumeOkFrame} from "rsocket-frames-ts";
import {readFrameTypeAndFlags} from "rsocket-core-ts";
import {RSocketClient} from "@/client/index.js";
import {capturedFrame, clientOptions, dataMimeType, tick} from "./client-test-helpers.js";
import {FakeTransportConnection} from "./fake-transport.js";

it.each([false, true])("cancels a channel during Resume without losing other demand (interrupted=%s)", async interrupted => {
    const first = new FakeTransportConnection();
    const client = await RSocketClient.connect(clientOptions(first, "one"));
    let finish!: () => void;
    const done = new Promise<void>(resolve => { finish = resolve; });
    async function* channel() {
        yield {data: {action: "start"}};
        await done;
    }

    const subscriptions: Subscription[] = [];
    const subscriber = {
        onSubscribe(subscription: Subscription) {
            subscriptions.push(subscription);
            subscription.request(1);
        },
        onNext() {},
        onComplete() {},
        onError() {}
    };
    client.requestStream({data: {topic: "events"}}).subscribe(subscriber);
    client.requestChannel(channel(), {channelPrefetch: false}).subscribe(subscriber);
    await tick();
    client.requestStream({data: {topic: "other"}}).subscribe(subscriber);
    const trigger = capturedFrame(first.sent[1]).header.streamId;
    const id = capturedFrame(first.sent[2]).header.streamId;
    const other = capturedFrame(first.sent[3]).header.streamId;
    first.receive(new RequestNFrame(id, 1).toUint8Array());
    await tick();
    first.disconnect();
    await tick();
    subscriptions[0]!.request(1);
    subscriptions[1]!.request(1);
    finish();
    await tick();
    subscriptions[2]!.request(3);

    class CancellingTransport extends FakeTransportConnection {
        override write(bytes: Uint8Array): void {
            super.write(bytes);
            const frame = capturedFrame(bytes);
            if (frame.type === FrameType.REQUEST_N && frame.header.streamId === trigger) {
                subscriptions[1]!.cancel();
                if (interrupted) this.disconnect();
            }
        }
    }
    const second = new CancellingTransport();
    try {
        const resume = RSocketClient.resume(clientOptions(second, "one"), {client});
        await tick();
        const position = first.sent.slice(1).reduce((sum, bytes) => sum + BigInt(bytes.length), 0n);
        second.receive(new ResumeOkFrame(position).toUint8Array());
        let retryFrames: Uint8Array[] = [];
        if (interrupted) {
            await expect(resume).rejects.toThrow();
            const third = new FakeTransportConnection();
            const retry = RSocketClient.resume(clientOptions(third, "one"), {client});
            await tick();
            const acknowledged = second.sent.slice(1).reduce((sum, bytes) => sum + BigInt(bytes.length), position);
            third.receive(new ResumeOkFrame(acknowledged).toUint8Array());
            await retry;
            retryFrames = third.sent.slice(1);
        } else {
            await resume;
        }
        const frames = [...second.sent.slice(1), ...retryFrames].map(bytes => capturedFrame(bytes));
        expect(frames.map(frame => [frame.header.streamId, frame.type])).toEqual([
            [trigger, FrameType.REQUEST_N], [id, FrameType.CANCEL], [other, FrameType.REQUEST_N]
        ]);
        expect((frames[2] as RequestNFrame).request).toBe(3);
    } finally {
        client.close();
    }
});

it("stops a fragmented channel payload if the first fragment triggers cancellation", async () => {
    let subscription!: Subscription;
    class CancellingTransport extends FakeTransportConnection {
        override write(bytes: Uint8Array): void {
            super.write(bytes);
            if ((readFrameTypeAndFlags(bytes) >>> 10) === FrameType.PAYLOAD) subscription.cancel();
        }
    }
    const transport = new CancellingTransport();
    const client = await RSocketClient.connect({...clientOptions(transport), maxFrameLength: 128});
    try {
        client.requestChannel([{data: "start"}, {data: "x".repeat(512)}], {channelPrefetch: false}).subscribe({
            onSubscribe(value) {
                subscription = value;
                value.request(1);
            },
            onNext() {},
            onComplete() {},
            onError() {}
        });
        await tick();
        const id = capturedFrame(transport.sent[1]).header.streamId;
        transport.receive(new RequestNFrame(id, 1).toUint8Array());
        await tick();
        expect(transport.sent.map(bytes => readFrameTypeAndFlags(bytes) >>> 10)).toEqual([
            FrameType.SETUP, FrameType.REQUEST_CHANNEL, FrameType.PAYLOAD, FrameType.CANCEL
        ]);
    } finally {
        client.close();
    }
});

it("preserves all fragments of a request without a response subscription", async () => {
    const transport = new FakeTransportConnection();
    const client = await RSocketClient.connect({...clientOptions(transport), maxFrameLength: 128});
    try {
        const data = "x".repeat(512);
        await client.fireAndForget({data}).block();
        const frames = transport.sent.slice(1);
        expect(frames.length).toBeGreaterThan(1);
        expect(readFrameTypeAndFlags(frames[0]!) >>> 10).toBe(FrameType.REQUEST_FNF);
        expect(frames.slice(1).every(bytes => (readFrameTypeAndFlags(bytes) >>> 10) === FrameType.PAYLOAD)).toBe(true);
        expect(readFrameTypeAndFlags(frames.at(-1)!) & PayloadFlag.FOLLOWS).toBe(0);
        expect(frames.reduce((sum, bytes) => sum + bytes.length - 6, 0)).toBe(JSON.stringify(data).length);
    } finally {
        client.close();
    }
});

it("keeps client stream IDs sequential when cancellation removes an unsent initial request", async () => {
    const first = new FakeTransportConnection();
    const client = await RSocketClient.connect(clientOptions(first, "one"));
    const codec = Object.create(dataMimeType) as typeof dataMimeType;
    codec.toPayload = (value: unknown) => {
        first.disconnect();
        return dataMimeType.toPayload(value);
    };
    const pending = client.requestStream({data: {topic: "never sent"}}, {dataMimeType: codec}).subscribe();
    expect(client.isSuspended).toBe(true);
    pending.dispose();
    const second = new FakeTransportConnection();
    try {
        const resume = RSocketClient.resume(clientOptions(second, "one"), {client});
        await tick();
        second.receive(new ResumeOkFrame(0n).toUint8Array());
        await resume;
        const next = client.requestStream({data: {topic: "first"}}).subscribe();
        expect(second.sent).toHaveLength(2);
        expect(capturedFrame(second.sent[1]).header.streamId).toBe(1);
        next.dispose();
    } finally {
        client.close();
    }
});
