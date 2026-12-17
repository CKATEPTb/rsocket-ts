/** Request-channel outbound cancellation and iterator ownership regressions. */
import {describe, expect, it} from "vitest";
import {FrameType, PayloadFrame, RequestNFrame, WellKnownMimeType} from "rsocket-frames-ts";
import type {RSocketPayloadInput} from "rsocket-core-ts";
import {RequestChannelController, RSocket} from "@";
import {RequestChannelOutbound} from "@/channel/outbound.js";
import type {StreamSession} from "@/stream/index.js";
import {dataMimeType, metadataMimeType, tick} from "./client-test-helpers.js";
import {FakeWebSocket} from "./websocket-fake.js";

describe("request-channel outbound", () => {
    it("pulls live commands only against credit through routing and persistent metadata", async () => {
        class Commands extends RequestChannelController<string> {
            protected readonly route = "commands";
            constructor() {
                super({channelPrefetch: false});
            }
        }
        const socket = new FakeWebSocket();
        const client = new RSocket({
            transport: {type: "websocket", url: "ws://localhost", factory: () => socket},
            setup: {mimetype: {data: dataMimeType, metadata: metadataMimeType}}
        });
        const ready = client.connect().block();
        socket.open();
        const connection = await ready;
        client.metadataUpdate(WellKnownMimeType.TEXT_PLAIN.toMetadata("default"));
        let pulls = 0;
        let command = "obsolete";
        async function* commands() {
            pulls++;
            yield "open";
            pulls++;
            yield command;
        }

        const subscription = client.process(Commands, commands()).subscribe();
        try {
            await tick();
            const opening = socket.decodeSent(1, metadataMimeType, dataMimeType);
            expect(opening.type).toBe(FrameType.REQUEST_CHANNEL);
            expect(pulls).toBe(0);

            socket.serverSend(new RequestNFrame(opening.header.streamId, 1));
            await tick();
            expect(pulls).toBe(1);
            expect(socket.sent).toHaveLength(3);

            command = "current";
            socket.serverSend(new RequestNFrame(opening.header.streamId, 1));
            await tick();
            expect(pulls).toBe(2);
            expect(socket.decodeSent(3, metadataMimeType, dataMimeType).payload?.payload).toBe("current");
            expect(socket.sent).toHaveLength(4);

            socket.serverSend(new RequestNFrame(opening.header.streamId, 1));
            await tick();
            expect((socket.decodeSent(4, metadataMimeType, dataMimeType) as PayloadFrame).isComplete()).toBe(true);
        } finally {
            subscription.dispose();
            connection?.disconnect();
        }
    });

    it("does not complete an empty source after reentrant cancellation of its initial frame", () => {
        let completes = 0;
        let outbound!: RequestChannelOutbound;
        outbound = new RequestChannelOutbound(
            {waitUntilWritable: () => undefined} as unknown as StreamSession,
            [],
            WellKnownMimeType.APPLICATION_JSON,
            WellKnownMimeType.MESSAGE_RSOCKET_COMPOSITE_METADATA,
            () => {
                outbound.abort();
                return 1;
            },
            () => {
                completes += 1;
            },
            () => undefined
        );

        outbound.start();

        expect(completes).toBe(0);
    });

    it("does not read ahead after a reentrant peer cancellation", () => {
        let reads = 0;
        let returns = 0;
        const input: Iterable<RSocketPayloadInput> = {
            [Symbol.iterator]() {
                return {
                    next() {
                        reads += 1;
                        return {done: false, value: {data: reads}};
                    },
                    return() {
                        returns += 1;
                        return {done: true, value: undefined};
                    }
                };
            }
        };
        let outbound!: RequestChannelOutbound;
        const session = {
            sendFrame: () => outbound.abort(),
            waitUntilWritable: () => undefined
        } as unknown as StreamSession;
        outbound = new RequestChannelOutbound(
            session,
            input,
            WellKnownMimeType.APPLICATION_JSON,
            WellKnownMimeType.MESSAGE_RSOCKET_COMPOSITE_METADATA,
            () => 1,
            () => undefined,
            () => undefined
        );
        outbound.addDemand(1);

        outbound.start();

        expect(reads).toBe(2);
        expect(returns).toBe(1);
    });
});
