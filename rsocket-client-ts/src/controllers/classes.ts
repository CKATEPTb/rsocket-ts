/**
 * Class-based declarative controller definitions.
 *
 * These classes support a Spring-like declaration style where an application
 * creates a small class, extends the interaction model, and assigns a protected
 * readonly `route` field with the server route name.
 */
import {controllerLogDefaults, normalizeLogOptions} from "@/logging/options.js";
import type {NormalizedRSocketLogOptions, RSocketLogInput} from "@/logging/types.js";
import {
    routeChannelInputFactory,
    routePayloadFactory,
    type RSocketRouteChannelInputFactory,
    type RSocketRoutePayloadFactory
} from "@/controllers/route.js";
import {
    normalizeRSocketRoute,
    type RSocketPayload,
    type RSocketPayloadFrame
} from "rsocket-core-ts";
import type {
    RSocketControllerKind,
    RSocketControllerRoute
} from "@/controllers/types.js";
import type {
    RSocketChannelInput,
    RSocketRequestOptions,
    RSocketStreamRequestOptions
} from "@/client/types.js";

/** Package-private instance state hidden behind an unexported symbol. */
const CONTROLLER_STATE = Symbol("RSocketController.state");
/** Type-only channel anchor hidden from controller subclasses. */
const CHANNEL_OUTBOUND = Symbol("RequestChannelController.outbound");

/** Mutable runtime state shared by a controller and its cached processor view. */
interface ControllerRuntime<Kind extends RSocketControllerKind = RSocketControllerKind> {
    readonly kind: Kind;
    readonly options: RSocketRequestOptions | undefined;
    logging: NormalizedRSocketLogOptions | undefined;
    channelInput: RSocketRouteChannelInputFactory | undefined;
    payload: RSocketRoutePayloadFactory | undefined;
}

/** Internal structural view used only after a public controller was materialized. */
interface InternalController {
    readonly [CONTROLLER_STATE]: ControllerRuntime;
    payload(...args: readonly unknown[]): RSocketPayload;
    input(source: RSocketChannelInput): RSocketChannelInput;
    response?(payload: RSocketPayloadFrame): unknown;
}

/**
 * Positional arguments expected by single-payload class controllers.
 */
export type ControllerPayloadArgs<Request> = [Request] extends [void]
    ? [] | [request: Request]
    : [request: Request];

/**
 * Positional arguments expected by request-channel class controllers.
 */
export type ControllerChannelArgs<Outbound> = [payloads: RSocketChannelInput<Outbound, any>];

/**
 * Union of class-based controller instances.
 */
export type AnyClassController =
    | FireAndForgetController<any>
    | RequestResponseController<any, any>
    | RequestStreamController<any, any>
    | RequestChannelController<any, any>;

/**
 * Shared runtime behavior for class-based controllers.
 */
abstract class RSocketRouteController<Kind extends RSocketControllerKind> {
    /** Immutable route metadata declared by each concrete controller class. */
    protected abstract readonly route: RSocketControllerRoute;

    private readonly [CONTROLLER_STATE]: ControllerRuntime<Kind>;

    /**
     * Creates a route controller with optional per-request encoding options.
     */
    constructor(kind: Kind, requestOptions?: RSocketRequestOptions) {
        this[CONTROLLER_STATE] = {
            kind,
            options: requestOptions,
            logging: undefined,
            channelInput: undefined,
            payload: undefined,
        };
    }

    /** Interaction model selected by the controller base class. */
    get kind(): Kind {
        return this[CONTROLLER_STATE].kind;
    }

    /** Request settings read at dispatch, including per-call decorator overrides. */
    get options(): RSocketRequestOptions | undefined {
        return this[CONTROLLER_STATE].options;
    }

    /**
     * Enables, updates, or disables logging for this controller instance.
     */
    log(options: RSocketLogInput = true): this {
        const state = this[CONTROLLER_STATE];
        const logging = normalizeLogOptions(
            options,
            controllerLogDefaults(state.kind),
            state.logging
        );
        state.logging = logging;
        return this;
    }
}

/** Shared request encoding hooks for interactions with one outbound payload. */
abstract class RSocketPayloadController<Kind extends RSocketControllerKind, Request>
    extends RSocketRouteController<Kind> {
    /** Converts a typed request value into the data sent to the declared route. */
    protected data(request: Request): unknown {
        return request;
    }

    /** Builds a routed envelope for this call. Subclasses can decorate its metadata. */
    protected payload(...args: ControllerPayloadArgs<Request>): RSocketPayload {
        const request = args.length === 0 ? undefined : this.data(args[0]);
        const state = controllerRuntime(this);
        const factory = state.payload ??= routePayloadFactory(normalizeRSocketRoute(this.route, false));
        return factory(request);
    }
}

/**
 * Base class for fire-and-forget controllers.
 *
 * Extend it and set `protected readonly route = "routeName"` in the subclass.
 */
export abstract class FireAndForgetController<Request = void>
    extends RSocketPayloadController<"fireAndForget", Request> {
    /** Creates a fire-and-forget declaration with optional request settings. */
    constructor(options?: RSocketRequestOptions) {
        super("fireAndForget", options);
    }
}

/**
 * Base class for request-response controllers.
 *
 * The first generic is the request body type and the second generic is the
 * decoded response body type.
 */
export abstract class RequestResponseController<Request = void, Response = unknown>
    extends RSocketPayloadController<"requestResponse", Request> {
    /** Creates a request-response declaration with optional request settings. */
    constructor(options?: RSocketRequestOptions) {
        super("requestResponse", options);
    }

    /**
     * Converts a response payload frame into the controller response type.
     */
    protected response(payload: RSocketPayloadFrame): Response {
        return payload.data as Response;
    }
}

/**
 * Base class for request-stream controllers.
 *
 * The first generic is the request body type and the second generic is the type
 * emitted for every response payload.
 */
export abstract class RequestStreamController<Request = void, Response = unknown>
    extends RSocketPayloadController<"requestStream", Request> {
    /** Creates a request-stream declaration with optional request settings. */
    constructor(options?: RSocketStreamRequestOptions) {
        super("requestStream", options);
    }

    /**
     * Converts a response payload frame into the controller response type.
     */
    protected response(payload: RSocketPayloadFrame): Response {
        return payload.data as Response;
    }
}

/**
 * Base class for request-channel controllers.
 *
 * The first generic is the outbound item type and the second generic is the
 * typed response item emitted by the responder.
 */
export abstract class RequestChannelController<Outbound = unknown, Response = unknown>
    extends RSocketRouteController<"requestChannel"> {
    declare private readonly [CHANNEL_OUTBOUND]: Outbound;

    /** Creates a request-channel declaration with optional request settings. */
    constructor(options?: RSocketStreamRequestOptions) {
        super("requestChannel", options);
    }

    /** Prepends routing metadata lazily. Override to route the first outbound item itself. */
    protected input(source: RSocketChannelInput<Outbound, any>): RSocketChannelInput {
        const state = controllerRuntime(this);
        const factory = state.channelInput ??= routeChannelInputFactory(normalizeRSocketRoute(this.route, false));
        return factory(source);
    }

    /**
     * Converts a response payload frame into the controller response type.
     */
    protected response(payload: RSocketPayloadFrame): Response {
        return payload.data as Response;
    }
}

/** Returns package-private controller state to the socket-scoped processor. */
export function controllerRuntime(controller: RSocketRouteController<RSocketControllerKind>): ControllerRuntime {
    return (controller as unknown as InternalController)[CONTROLLER_STATE];
}

/** Invokes the controller's payload hook on the supplied instance or decorator. */
export function controllerPayload(
    controller: AnyClassController,
    args: readonly unknown[]
): RSocketPayload {
    return (controller as unknown as InternalController).payload(...args);
}

/** Invokes the channel hook without consuming the caller's source. */
export function controllerChannelInput(
    controller: AnyClassController,
    input: RSocketChannelInput<any, any>
): RSocketChannelInput<any, any> {
    return (controller as unknown as InternalController).input(input);
}

type ResponseDecoder = (payload: RSocketPayloadFrame) => unknown;
// Proxies can share the underlying controller state while supplying different response hooks.
const decoders = new WeakMap<AnyClassController, ResponseDecoder>();

/** Reuses a decoder only for the exact controller instance supplied to process(). */
export function controllerDecoder(controller: AnyClassController): ResponseDecoder {
    const cached = decoders.get(controller);
    if (cached !== undefined) return cached;
    const internal = controller as unknown as InternalController;
    const decode: ResponseDecoder = (payload) => internal.response?.(payload);
    decoders.set(controller, decode);
    return decode;
}
