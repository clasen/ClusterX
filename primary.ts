import cluster from "node:cluster";
import type { Worker as ClusterWorker } from "node:cluster";
import net from "node:net";
import { EventEmitter } from "node:events";
import StickyCluster from "./sticky-cluster.ts";
import type { ClusterLogger, StickyClusterOptions } from "./sticky-cluster.ts";
import hash from "./hash.ts";

/** Synchronously picks a worker index from 0 to count - 1 before any data is read. */
export type SelectWorker = (connection: net.Socket, count: number) => number;

export type OnWorker = (worker: ClusterWorker, index: number) => void;

export interface PrimaryOptions extends StickyClusterOptions {
    workers: number;
    shutdownTimeoutMs: number;
    selectWorker?: SelectWorker;
    onWorker: OnWorker;
}

export default class Primary extends EventEmitter {
    declare log: ClusterLogger;
    declare workerCount: number;
    declare shutdownTimeoutMs: number;
    declare selectWorker: SelectWorker;
    declare onWorker: OnWorker;
    declare sticky: StickyCluster;
    declare workers: Map<number, ClusterWorker>;
    declare exitListeners: Map<ClusterWorker, () => void>;
    declare server: net.Server | null;
    declare onServerError?: (error: Error) => void;
    declare started: boolean;
    declare closed: boolean;
    declare closing: Promise<void> | null;

    constructor({
        logger = console,
        workers,
        maxPendingConnections,
        pendingConnectionTimeoutMs,
        shutdownTimeoutMs,
        selectWorker = (connection, count) => hash(connection.remoteAddress || "") % count,
        onWorker,
    }: PrimaryOptions) {
        super();
        if (!Number.isSafeInteger(workers) || workers <= 0) {
            throw new TypeError("cluster workers must be a positive integer");
        }
        if (!Number.isSafeInteger(shutdownTimeoutMs) || shutdownTimeoutMs <= 0) {
            throw new TypeError("cluster shutdownTimeoutMs must be a positive integer");
        }
        if (typeof selectWorker !== "function" || typeof onWorker !== "function") {
            throw new TypeError("cluster selectWorker and onWorker must be functions");
        }
        this.log = logger;
        this.workerCount = workers;
        this.shutdownTimeoutMs = shutdownTimeoutMs;
        this.selectWorker = selectWorker;
        this.onWorker = onWorker;
        this.sticky = new StickyCluster({ logger, maxPendingConnections, pendingConnectionTimeoutMs });
        this.workers = new Map();
        this.exitListeners = new Map();
        this.server = null;
        this.started = false;
        this.closed = false;
        this.closing = null;
    }

    async start(port?: number) {
        if (!cluster.isPrimary) throw new Error("ClusterX primary requires the primary process");
        if (this.closed) throw new Error("ClusterX primary is closed");
        if (this.started) throw new Error("ClusterX primary is already started");
        this.started = true;
        if (port === undefined) {
            for (let index = 0; index < this.workerCount; index++) this.spawn(index);
            return this;
        }
        this.server = net.createServer({ pauseOnConnect: true }, connection => this.route(connection));
        this.onServerError = error => this.emit("error", error);
        try {
            // this.server stays set until close, which settles this promise first.
            await new Promise<void>((resolve, reject) => {
                const cleanup = () => {
                    this.server!.off("error", onError);
                    this.server!.off("listening", onListening);
                    this.server!.off("close", onClose);
                };
                const onError = (error: unknown) => {
                    cleanup();
                    reject(error);
                };
                const onClose = () => onError(new Error("ClusterX primary is closed"));
                const onListening = () => {
                    cleanup();
                    this.server!.on("error", this.onServerError!);
                    resolve();
                };
                this.server!.once("error", onError);
                this.server!.once("listening", onListening);
                this.server!.once("close", onClose);
                try {
                    this.server!.listen(port);
                } catch (error) {
                    onError(error);
                }
            });
            if (this.closed) throw new Error("ClusterX primary is closed");
            for (let index = 0; index < this.workerCount; index++) this.spawn(index);
            if (this.closed) throw new Error("ClusterX primary is closed");
            return this;
        } catch (error) {
            await this.close();
            throw error;
        }
    }

    route(connection: net.Socket, head?: Buffer) {
        if (this.closed) {
            connection.destroy();
            return;
        }
        try {
            const index = this.selectWorker(connection, this.workerCount);
            this.sticky.route(index, connection, head);
        } catch (error) {
            connection.destroy();
            this.emit("error", error);
        }
    }

    spawn(index: number) {
        if (this.closed) throw new Error("ClusterX primary is closed");
        const worker = cluster.fork();
        this.workers.set(index, worker);
        const onExit = () => {
            this.exitListeners.delete(worker);
            this.workers.delete(index);
            if (this.closed) return;
            this.log.warn("respawning worker", index);
            try {
                this.spawn(index);
            } catch (error) {
                this.emit("error", error);
            }
        };
        this.exitListeners.set(worker, onExit);
        worker.once("exit", onExit);
        this.sticky.registerWorker(index, worker);
        this.onWorker(worker, index);
    }

    close() {
        if (this.closing) return this.closing;
        this.closed = true;
        this.closing = Promise.resolve().then(() => this.stop());
        this.sticky.close();
        return this.closing;
    }

    async stop() {
        const serverClosed = new Promise<void>((resolve, reject) => {
            if (!this.server) return resolve();
            this.server.close((error?: NodeJS.ErrnoException) => {
                // start sets onServerError together with the server.
                this.server!.off("error", this.onServerError!);
                if (error && error.code !== "ERR_SERVER_NOT_RUNNING") reject(error);
                else resolve();
            });
        });
        const workersClosed = [...this.workers.values()].map(
            worker =>
                new Promise<void>(resolve => {
                    // spawn registers an exit listener for every worker it tracks.
                    worker.off("exit", this.exitListeners.get(worker)!);
                    this.exitListeners.delete(worker);
                    if (worker.isDead()) return resolve();
                    const timeout = setTimeout(() => worker.kill("SIGKILL"), this.shutdownTimeoutMs);
                    worker.once("exit", () => {
                        clearTimeout(timeout);
                        resolve();
                    });
                    worker.kill("SIGTERM");
                }),
        );
        const results = await Promise.allSettled([serverClosed, ...workersClosed]);
        this.workers.clear();
        const failed = results.find(result => result.status === "rejected");
        if (failed) throw failed.reason;
    }
}
