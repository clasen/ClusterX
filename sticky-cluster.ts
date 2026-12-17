import type { Socket } from "node:net";

const CONNECTION = "sticky-session:connection";
const READY = "sticky-session:ready";
const CLOSED = "sticky cluster is closed";
const EMPTY = Buffer.alloc(0);

export interface ClusterLogger {
    warn(...args: unknown[]): void;
    error(...args: unknown[]): void;
}

export interface StickyClusterOptions {
    logger?: ClusterLogger;
    maxPendingConnections: number;
    pendingConnectionTimeoutMs: number;
}

/** IPC envelope that carries a connection handle; head is base64 of the bytes already read. */
export interface ConnectionMessage {
    type: typeof CONNECTION;
    head: string;
}

/** Receives a transferred connection with the bytes its sender already read from it. */
export type ConnectionAcceptor = (connection: Socket, head: Buffer) => void;

/** The primary's side of a child's IPC channel, such as a `cluster.Worker`. */
export interface StickyWorker {
    send(message: ConnectionMessage, connection: Socket, callback: (error?: Error | null) => void): unknown;
    on(event: "message", listener: (message: unknown) => void): unknown;
    once(event: "disconnect" | "exit", listener: () => void): unknown;
    off(event: "message", listener: (message: unknown) => void): unknown;
    off(event: "disconnect" | "exit", listener: () => void): unknown;
}

/** The child's side of its IPC channel, such as `process` in a cluster worker. */
export interface StickyProcess {
    on(event: "message", listener: (message: unknown, connection?: Socket) => void): unknown;
    off(event: "message", listener: (message: unknown, connection?: Socket) => void): unknown;
    send?(message: typeof READY): unknown;
}

interface PendingConnection {
    onClose: () => void;
    timeout: NodeJS.Timeout;
    head: Buffer;
}

interface WorkerState {
    pendingConnections: Map<Socket, PendingConnection>;
    worker?: StickyWorker | null;
    ready?: boolean;
}

export default class StickyCluster {
    declare log: ClusterLogger;
    declare maxPendingConnections: number;
    declare pendingConnectionTimeoutMs: number;
    declare pendingConnectionCount: number;
    declare acceptConnection: ConnectionAcceptor | null;
    declare processRef: StickyProcess | null;
    declare workers: Map<number, WorkerState>;
    declare observedConnections: WeakSet<Socket>;
    declare detachers: Set<() => void>;
    declare closed: boolean;

    constructor({ logger = console, maxPendingConnections, pendingConnectionTimeoutMs }: StickyClusterOptions) {
        if (!Number.isInteger(maxPendingConnections) || maxPendingConnections <= 0) {
            throw new TypeError("sticky maxPendingConnections must be a positive integer");
        }
        if (!Number.isInteger(pendingConnectionTimeoutMs) || pendingConnectionTimeoutMs <= 0) {
            throw new TypeError("sticky pendingConnectionTimeoutMs must be a positive integer");
        }

        this.log = logger;
        this.maxPendingConnections = maxPendingConnections;
        this.pendingConnectionTimeoutMs = pendingConnectionTimeoutMs;
        this.pendingConnectionCount = 0;
        this.acceptConnection = null;
        this.processRef = null;
        this.workers = new Map();
        this.observedConnections = new WeakSet();
        this.detachers = new Set();
        this.closed = false;
    }

    observe(connection: Socket) {
        if (this.observedConnections.has(connection)) {
            return;
        }

        this.observedConnections.add(connection);
        connection.on("error", (error: NodeJS.ErrnoException) => {
            if (error.code !== "ECONNRESET") {
                this.log.error("sticky connection", error);
            }
        });
    }

    send(worker: Pick<StickyWorker, "send">, connection: Socket, head: Buffer, onFailure?: () => void) {
        this.observe(connection);

        const onDispatch = (error: unknown) => {
            if (!error) {
                return;
            }

            this.log.error("sticky connection dispatch", error);
            connection.destroy();
            onFailure?.();
        };

        try {
            worker.send({ type: CONNECTION, head: head.toString("base64") }, connection, onDispatch);
        } catch (error) {
            onDispatch(error);
        }
    }

    registerWorker(index: number, worker: StickyWorker) {
        if (this.closed) {
            throw new Error(CLOSED);
        }

        const state: WorkerState = this.workers.get(index) || {
            pendingConnections: new Map(),
        };

        state.worker = worker;
        state.ready = false;
        this.workers.set(index, state);

        const onMessage = (message: unknown) => {
            if (message !== READY || state.worker !== worker) {
                return;
            }

            state.ready = true;
            this.drain(state);
        };
        worker.on("message", onMessage);

        const onUnavailable = () => {
            worker.off("message", onMessage);
            if (state.worker === worker) {
                state.worker = null;
                state.ready = false;
            }
        };

        const onExit = () => {
            this.detachers.delete(detach);
            worker.off("disconnect", onUnavailable);
            onUnavailable();
        };

        const detach = () => {
            worker.off("message", onMessage);
            worker.off("disconnect", onUnavailable);
            worker.off("exit", onExit);
        };

        worker.once("disconnect", onUnavailable);
        worker.once("exit", onExit);
        this.detachers.add(detach);
    }

    dispatch(state: WorkerState, connection: Socket, head: Buffer) {
        // Dispatch runs only while the state is ready, which requires a registered worker.
        const worker = state.worker!;
        // Keep handle transfers out of Node's IPC queue so session replies can interleave.
        state.ready = false;
        this.send(worker, connection, head, () => {
            setImmediate(() => {
                if (this.closed || state.worker !== worker) return;
                state.ready = true;
                this.drain(state);
            });
        });
    }

    drain(state: WorkerState) {
        if (this.closed || !state.ready) return;
        for (const [connection, { head }] of state.pendingConnections) {
            this.removePendingConnection(state, connection);
            if (connection.destroyed) continue;
            this.dispatch(state, connection, head);
            return;
        }
    }

    route(index: number, connection: Socket, head: Buffer = EMPTY) {
        if (this.closed) {
            throw new Error(CLOSED);
        }

        const state = this.workers.get(index);

        if (!state) {
            throw new Error(`sticky worker ${index} is not registered`);
        }

        if (connection.destroyed) return;

        if (state.ready) {
            this.dispatch(state, connection, head);
            return;
        }

        this.observe(connection);

        if (this.pendingConnectionCount >= this.maxPendingConnections) {
            this.log.warn("sticky connection queue full", index);
            connection.destroy();
            return;
        }

        const onClose = () => this.removePendingConnection(state, connection);
        const timeout = setTimeout(() => {
            if (!this.removePendingConnection(state, connection)) {
                return;
            }

            this.log.warn("sticky connection queue timeout", index);
            connection.destroy();
        }, this.pendingConnectionTimeoutMs);
        timeout.unref?.();

        state.pendingConnections.set(connection, { onClose, timeout, head });
        this.pendingConnectionCount++;
        connection.once("close", onClose);
    }

    removePendingConnection(state: WorkerState, connection: Socket) {
        const pending = state.pendingConnections.get(connection);
        if (!pending) {
            return false;
        }

        state.pendingConnections.delete(connection);
        this.pendingConnectionCount--;
        clearTimeout(pending.timeout);
        connection.off("close", pending.onClose);
        return true;
    }

    listen(processRef: StickyProcess) {
        if (this.closed) {
            throw new Error(CLOSED);
        }
        if (this.processRef) {
            throw new Error("sticky cluster is already listening");
        }

        this.processRef = processRef;
        const onMessage = (message: unknown, connection?: Socket) => {
            if ((message as Partial<ConnectionMessage> | null | undefined)?.type !== CONNECTION) {
                return;
            }

            if (!this.acceptConnection) {
                this.log.error("sticky connection received before ready");
                connection?.destroy();
                return;
            }

            if (connection) {
                this.observe(connection);
                this.acceptConnection(connection, Buffer.from((message as ConnectionMessage).head, "base64"));
            }
            // A cluster worker always has an IPC channel.
            processRef.send!(READY);
        };
        processRef.on("message", onMessage);
        this.detachers.add(() => processRef.off("message", onMessage));

        return this;
    }

    ready(handler: ConnectionAcceptor) {
        if (this.closed) {
            throw new Error(CLOSED);
        }
        if (!this.processRef) {
            throw new Error("sticky cluster is not listening");
        }
        if (this.acceptConnection) {
            throw new Error("sticky cluster is already ready");
        }

        this.acceptConnection = handler;
        this.processRef.send!(READY);
    }

    close() {
        if (this.closed) {
            return;
        }

        this.closed = true;
        for (const detach of this.detachers) {
            detach();
        }
        this.detachers.clear();

        for (const state of this.workers.values()) {
            for (const connection of [...state.pendingConnections.keys()]) {
                this.removePendingConnection(state, connection);
                connection.destroy();
            }
            state.worker = null;
            state.ready = false;
        }

        this.processRef = null;
        this.acceptConnection = null;
    }
}
