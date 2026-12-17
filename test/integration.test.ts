import assert from "node:assert/strict";
import cluster from "node:cluster";
import net from "node:net";
import { EventEmitter } from "node:events";
import test from "node:test";
import ClusterX, { serverHandler } from "../index.ts";

interface FakeChild extends EventEmitter {
    isDead(): boolean;
    kill(): void;
    send(message: unknown, socket: net.Socket, callback: () => void): void;
}

interface FakeListener extends EventEmitter {
    listen(): void;
    close(callback: () => void): void;
}

interface FakeServer extends EventEmitter {
    listen(): never;
    close(): never;
}

interface FakeSocket extends EventEmitter {
    remoteAddress: string;
    destroyed: boolean;
    resume(): void;
    destroy(): void;
}

test("the public API connects primary and worker after asynchronous application setup", async t => {
    const roleDescriptor = Object.getOwnPropertyDescriptor(cluster, "isPrimary")!;
    const sendDescriptor = Object.getOwnPropertyDescriptor(process, "send");
    t.after(() => {
        Object.defineProperty(cluster, "isPrimary", roleDescriptor);
        if (sendDescriptor) Object.defineProperty(process, "send", sendDescriptor);
        else delete process.send;
    });
    Object.defineProperty(cluster, "isPrimary", { value: true, configurable: true });
    const child = new EventEmitter() as FakeChild;
    let dead = false;
    child.isDead = () => dead;
    child.kill = () => {
        dead = true;
        child.emit("exit", 0, null);
    };
    child.send = (message, socket, callback) => {
        process.emit("message", message, socket);
        callback();
    };
    const messages: unknown[] = [];
    Object.defineProperty(process, "send", {
        configurable: true,
        value: (message: unknown) => {
            messages.push(message);
            child.emit("message", message);
        },
    });
    const fork = t.mock.method(cluster, "fork", () => child);
    const listener = new EventEmitter() as FakeListener;
    listener.listen = () => queueMicrotask(() => listener.emit("listening"));
    listener.close = callback => {
        listener.emit("close");
        callback();
    };
    t.mock.method(net, "createServer", (options: net.ServerOpts, accept: (socket: net.Socket) => void) => {
        listener.on("connection", accept);
        return listener;
    });
    const options = {
        port: 4321,
        workers: 1,
        maxPendingConnections: 10,
        pendingConnectionTimeoutMs: 1000,
        shutdownTimeoutMs: 50,
    };
    const cleanup: string[] = [];
    const primary = new ClusterX({
        ...options,
        primary: {
            close() {
                cleanup.push("primary");
            },
        },
        worker: {
            start(): never {
                assert.fail("primary must not initialize the worker application");
            },
        },
    });
    await primary.start();
    t.after(() => primary.close());
    Object.defineProperty(cluster, "isPrimary", { value: false, configurable: true });
    let releaseSetup!: () => void, enteredSetup!: () => void;
    const gate = new Promise<void>(resolve => {
        releaseSetup = resolve;
    });
    const entered = new Promise<void>(resolve => {
        enteredSetup = resolve;
    });
    const server = new EventEmitter() as FakeServer;
    server.listen = () => assert.fail("ClusterX must not start the application's server");
    server.close = () => assert.fail("the application owns its server lifecycle");
    const accepted: unknown[] = [];
    server.on("connection", socket => accepted.push(socket));
    const worker = new ClusterX({
        ...options,
        primary: {
            start() {
                assert.fail("worker must not initialize primary resources");
            },
        },
        worker: {
            async start() {
                enteredSetup();
                await gate;
                return serverHandler(server);
            },
            close() {
                cleanup.push("worker");
            },
        },
    });
    t.after(() => worker.close());
    const starting = worker.start();
    await entered;
    const socket = new EventEmitter() as FakeSocket;
    socket.remoteAddress = "127.0.0.1";
    let resumed = false;
    socket.resume = () => {
        resumed = true;
    };
    socket.destroy = () => {
        socket.destroyed = true;
        socket.emit("close");
    };
    listener.emit("connection", socket);
    assert.deepEqual(messages, []);
    assert.deepEqual(accepted, []);
    releaseSetup();
    assert.equal(await starting, worker);
    assert.deepEqual(accepted, [socket]);
    assert.equal(resumed, true);
    socket.destroy();
    await worker.close();
    await primary.close();
    assert.deepEqual(cleanup, ["worker", "primary"]);
    assert.equal(fork.mock.callCount(), 1);
});
