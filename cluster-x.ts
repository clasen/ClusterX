import cluster from "node:cluster";
import type { Worker as ClusterWorker } from "node:cluster";
import { EventEmitter } from "node:events";
import type { Socket } from "node:net";
import Primary from "./primary.ts";
import type { SelectWorker } from "./primary.ts";
import type { ClusterLogger } from "./sticky-cluster.ts";
import Worker from "./worker.ts";
import type { ConnectionHandler } from "./worker.ts";

export type ClusterRole = "primary" | "worker";

/** Hooks for the primary process; start and close may return a promise, which is awaited. */
export interface PrimaryHooks {
    start?(): unknown;
    /** Runs synchronously for every forked child, including replacements. */
    onWorker?(worker: ClusterWorker, index: number): void;
    close?(): unknown;
}

/** Hooks for each worker process; start resolves the connection handler once setup completes. */
export interface WorkerHooks {
    start(): ConnectionHandler | PromiseLike<ConnectionHandler>;
    close?(): unknown;
}

export interface ClusterXOptions {
    logger?: ClusterLogger;
    /** Omit to route connections accepted elsewhere through route(). */
    port?: number;
    workers: number;
    maxPendingConnections: number;
    pendingConnectionTimeoutMs: number;
    shutdownTimeoutMs: number;
    selectWorker?: SelectWorker;
    primary?: PrimaryHooks;
    worker: WorkerHooks;
}

function validateHooks<T extends object>(hooks: T, role: ClusterRole, names: (keyof T & string)[]) {
    if (hooks === null || typeof hooks !== "object" || Array.isArray(hooks)) {
        throw new TypeError(`ClusterX ${role} must be an object`);
    }
    for (const name of names) {
        if (hooks[name] !== undefined && typeof hooks[name] !== "function") {
            throw new TypeError(`ClusterX ${role}.${name} must be a function`);
        }
    }
}

/**
 * Runs primary.start before forking, then primary.onWorker synchronously for each child.
 * worker.start returns a connection handler after application setup is complete.
 * ClusterX resumes each socket after its handler completes; serverHandler adapts Node servers.
 * The selected role's close hook runs after its transport stops, including failed startup.
 * Server lifecycle, signal handling and process termination belong to the application.
 * logger is optional and defaults to console; custom loggers provide warn and error.
 */
export default class ClusterX extends EventEmitter {
    #role: ClusterRole;
    #runtime: Primary | Worker;
    #hooks: PrimaryHooks | WorkerHooks;
    #port: number | undefined;
    #started = false;
    #closed = false;
    #initializing: Promise<unknown> | undefined;
    #initializationStarted = false;
    #runtimeClosing: Promise<void> | undefined;
    #closing: Promise<void> | undefined;
    #onError = (error: unknown) => this.emit("error", error);

    constructor({
        logger = console,
        port,
        workers,
        maxPendingConnections,
        pendingConnectionTimeoutMs,
        shutdownTimeoutMs,
        selectWorker,
        primary = {},
        worker,
    }: ClusterXOptions) {
        super();
        if (!logger || typeof logger.warn !== "function" || typeof logger.error !== "function") {
            throw new TypeError("ClusterX logger must provide warn and error methods");
        }
        if (port !== undefined && (!Number.isInteger(port) || port < 0 || port > 65535)) {
            throw new TypeError("ClusterX port must be an integer from 0 to 65535");
        }
        if (!Number.isSafeInteger(workers) || workers <= 0) {
            throw new TypeError("ClusterX workers must be a positive integer");
        }
        if (!Number.isSafeInteger(shutdownTimeoutMs) || shutdownTimeoutMs <= 0) {
            throw new TypeError("ClusterX shutdownTimeoutMs must be a positive integer");
        }
        if (selectWorker !== undefined && typeof selectWorker !== "function") {
            throw new TypeError("ClusterX selectWorker must be a function");
        }
        validateHooks(primary, "primary", ["start", "onWorker", "close"]);
        validateHooks(worker, "worker", ["start", "close"]);
        if (typeof worker.start !== "function") {
            throw new TypeError("ClusterX worker.start must be a function");
        }
        this.#role = cluster.isPrimary ? "primary" : "worker";
        this.#port = port;
        this.#hooks = this.#role === "primary" ? primary : worker;
        const options = { logger, maxPendingConnections, pendingConnectionTimeoutMs, shutdownTimeoutMs };
        this.#runtime =
            this.#role === "primary"
                ? new Primary({
                      ...options,
                      workers,
                      selectWorker,
                      onWorker: (child, index) => primary.onWorker?.(child, index),
                  })
                : new Worker(options);
        this.#runtime.on("error", this.#onError);
    }

    get role() {
        return this.#role;
    }

    /** Routes a connection accepted elsewhere; head holds bytes already read from it. */
    route(connection: Socket, head?: Buffer) {
        if (this.#role !== "primary") throw new Error("ClusterX routes connections in the primary");
        if (!this.#started) throw new Error("ClusterX is not started");
        (this.#runtime as Primary).route(connection, head);
    }

    async start() {
        if (this.#closed) throw new Error("ClusterX is closed");
        if (this.#started) throw new Error("ClusterX is already started");
        this.#started = true;
        try {
            if (this.#role === "primary") {
                await this.#initialize();
                if (this.#closed) throw new Error("ClusterX is closed");
                await (this.#runtime as Primary).start(this.#port);
            } else {
                await (this.#runtime as Worker).start(() => this.#initialize());
            }
            if (this.#closed) throw new Error("ClusterX is closed");
            return this;
        } catch (error) {
            try {
                await this.close();
            } catch (closeError) {
                throw new AggregateError([error, closeError], "ClusterX startup and cleanup failed");
            }
            throw error;
        }
    }

    #initialize() {
        this.#initializing = Promise.resolve().then(() => {
            if (this.#closed) throw new Error("ClusterX is closed");
            this.#initializationStarted = true;
            return this.#hooks.start?.();
        });
        return this.#initializing;
    }

    close() {
        if (this.#closing) return this.#closing;
        this.#closed = true;
        this.#closing = Promise.resolve().then(() => this.#stop());
        this.#runtimeClosing = this.#runtime.close();
        return this.#closing;
    }

    async #stop() {
        const [, runtime] = await Promise.allSettled([this.#initializing, this.#runtimeClosing]);
        const errors: unknown[] = runtime.status === "rejected" ? [runtime.reason] : [];
        try {
            if (this.#initializationStarted) await this.#hooks.close?.();
        } catch (error) {
            errors.push(error);
        } finally {
            this.#runtime.off("error", this.#onError);
        }
        if (errors.length === 1) throw errors[0];
        if (errors.length > 1) throw new AggregateError(errors, "ClusterX cleanup failed");
    }
}
