import { EventEmitter } from "node:events";
import type { Socket } from "node:net";
import StickyCluster from "./sticky-cluster.ts";
import type { StickyClusterOptions } from "./sticky-cluster.ts";

const CLOSED = "ClusterX worker is closed";

/** Sets up an accepted connection; ClusterX resumes it once the returned promise settles. */
export type ConnectionHandler = (connection: Socket) => void | PromiseLike<void>;

export interface WorkerOptions extends StickyClusterOptions {
    shutdownTimeoutMs: number;
}

/** Child-process runtime: it hands IPC connections to a handler resolved by the factory. */
export default class Worker extends EventEmitter {
    declare shutdownTimeoutMs: number;
    declare sticky: StickyCluster;
    declare connections: Map<Socket, () => void>;
    declare factory: Promise<unknown> | null;
    declare handler: ConnectionHandler | null;
    declare onDrained: (() => void) | null;
    declare started: boolean;
    declare closed: boolean;
    declare closing: Promise<void> | null;

    constructor({
        logger = console,
        maxPendingConnections,
        pendingConnectionTimeoutMs,
        shutdownTimeoutMs,
    }: WorkerOptions) {
        super();
        if (!Number.isSafeInteger(shutdownTimeoutMs) || shutdownTimeoutMs <= 0) {
            throw new TypeError("ClusterX worker shutdownTimeoutMs must be a positive integer");
        }

        this.shutdownTimeoutMs = shutdownTimeoutMs;
        this.sticky = new StickyCluster({ logger, maxPendingConnections, pendingConnectionTimeoutMs });
        this.connections = new Map();
        this.factory = null;
        this.handler = null;
        this.onDrained = null;
        this.started = false;
        this.closed = false;
        this.closing = null;
    }

    /** The factory's result is validated here, so it may resolve anything. */
    async start(factory: () => unknown) {
        if (this.closed) throw new Error(CLOSED);
        if (this.started) throw new Error("ClusterX worker is already started");
        this.started = true;

        // Install IPC handling before setup; announce readiness only after setup completes.
        this.sticky.listen(process);

        const pending = Promise.resolve().then(factory);
        this.factory = pending;
        let handler;
        try {
            handler = await pending;
        } finally {
            if (this.factory === pending) this.factory = null;
        }

        if (this.closed) throw new Error(CLOSED);
        if (typeof handler !== "function") {
            throw new TypeError("ClusterX worker factory must resolve a handler function");
        }

        this.handler = handler as ConnectionHandler;
        this.sticky.ready((connection, head) => this.accept(connection, head));
        return this;
    }

    close() {
        if (this.closing) return this.closing;
        this.closed = true;
        this.closing = Promise.resolve().then(() => this.stop());
        this.sticky.close();
        return this.closing;
    }

    accept(connection: Socket, head: Buffer) {
        this.track(connection);
        // Bytes the sender already read, such as a TLS ClientHello, go back on the stream. The
        // handler then owns the flow: resuming would pass them by a TLS wrapper over the socket.
        if (head.length > 0) connection.unshift(head);
        const resume = () => {
            if (head.length === 0 && !connection.destroyed) connection.resume();
        };

        try {
            // The sticky transport accepts connections only after start installs the handler.
            const setup = this.handler!(connection);
            if (setup && typeof setup.then === "function") {
                void Promise.resolve(setup)
                    .then(resume)
                    .catch(error => this.fail(connection, error));
                return;
            }
            resume();
        } catch (error) {
            this.fail(connection, error);
        }
    }

    track(connection: Socket) {
        const onClose = () => {
            this.connections.delete(connection);
            if (this.connections.size === 0) this.onDrained?.();
        };
        connection.once("close", onClose);
        this.connections.set(connection, onClose);
    }

    fail(connection: Socket, error: unknown) {
        connection.destroy();
        // Complete the IPC receipt before handing the failure to application error listeners.
        queueMicrotask(() => {
            if (!this.closed) this.emit("error", error);
        });
    }

    async stop() {
        const pending = this.factory;
        if (pending) {
            try {
                await pending;
            } catch {
                // start reports the factory failure
            }
        }

        // Accepted sockets close on their own; the deadline bounds a stuck drain.
        if (this.connections.size > 0) {
            await new Promise<void>(resolve => {
                const timeout = setTimeout(() => {
                    for (const connection of this.connections.keys()) connection.destroy();
                    resolve();
                }, this.shutdownTimeoutMs);
                this.onDrained = () => {
                    clearTimeout(timeout);
                    resolve();
                };
            });
        }

        this.onDrained = null;
        for (const [connection, onClose] of this.connections) connection.off("close", onClose);
        this.connections.clear();
        this.handler = null;
    }
}
