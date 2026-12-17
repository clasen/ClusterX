import assert from "node:assert/strict";
import cluster from "node:cluster";
import net from "node:net";
import { EventEmitter } from "node:events";
import test from "node:test";
import type { TestContext } from "node:test";
import Primary from "../primary.ts";
import type { PrimaryOptions } from "../primary.ts";
import type { ConnectionMessage } from "../sticky-cluster.ts";

class FakeWorker extends EventEmitter {
    dead = false;
    signals: string[] = [];
    sent: [ConnectionMessage, net.Socket][] = [];
    exitOnTerminate = true;

    send(message: ConnectionMessage, connection: net.Socket, callback: () => void) {
        this.sent.push([message, connection]);
        callback();
    }

    isDead() {
        return this.dead;
    }

    kill(signal: string) {
        this.signals.push(signal);
        if (this.exitOnTerminate || signal === "SIGKILL") this.exit();
    }

    exit() {
        this.dead = true;
        this.emit("exit", 0, null);
    }
}

class FakeServer extends EventEmitter {
    declare port?: number;
    closed = false;

    listen(port?: number) {
        this.port = port;
        queueMicrotask(() => this.emit("listening"));
    }

    close(callback: (error?: Error) => void) {
        this.closed = true;
        this.emit("close");
        callback();
    }
}

interface FakeSocket extends EventEmitter {
    remoteAddress: string | undefined;
    destroyed: boolean;
    destroy(): void;
}

function connection(remoteAddress: string | undefined = "127.0.0.1") {
    const socket = new EventEmitter() as FakeSocket;
    socket.remoteAddress = remoteAddress;
    socket.destroyed = false;
    socket.destroy = () => {
        socket.destroyed = true;
        socket.emit("close");
    };
    return socket as FakeSocket & net.Socket;
}

function setup(t: TestContext, overrides: Partial<PrimaryOptions> = {}) {
    const server = new FakeServer();
    const workers: FakeWorker[] = [],
        registered: [unknown, number][] = [],
        errors: Error[] = [];
    t.mock.method(net, "createServer", (options: net.ServerOpts, accept: (socket: net.Socket) => void) => {
        assert.equal(options.pauseOnConnect, true);
        server.on("connection", accept);
        return server;
    });
    t.mock.method(cluster, "fork", () => {
        const worker = new FakeWorker();
        workers.push(worker);
        return worker;
    });
    const manager = new Primary({
        logger: { warn() {}, error() {} },
        workers: 2,
        maxPendingConnections: 10,
        pendingConnectionTimeoutMs: 1000,
        shutdownTimeoutMs: 50,
        selectWorker: (socket, count) => Number(socket.remoteAddress) % count,
        onWorker: (worker, index) => registered.push([worker, index]),
        ...overrides,
    });
    manager.on("error", error => errors.push(error));
    t.after(async () => {
        if (!manager.closed) await manager.close();
    });
    return { manager, server, workers, registered, errors };
}

test("starts paused TCP routing and registers each worker with the application", async t => {
    const { manager, server, workers, registered } = setup(t);
    await manager.start(4321);
    assert.equal(server.port, 4321);
    assert.deepEqual(registered, [
        [workers[0], 0],
        [workers[1], 1],
    ]);
    const socket = connection("3");
    server.emit("connection", socket);
    assert.equal(workers[1].sent.length, 0);
    workers[1].emit("message", "sticky-session:ready");
    assert.deepEqual(workers[1].sent, [[{ type: "sticky-session:connection", head: "" }, socket]]);
    assert.equal(workers[0].sent.length, 0);
    await assert.rejects(manager.start(4321), /already started/);
});

test("default IP routing preserves the original string-hash worker assignments", async t => {
    const { manager, server, workers } = setup(t, { workers: 8, selectWorker: undefined });
    await manager.start(4321);
    for (const [address, index] of [
        ["127.0.0.1", 6],
        ["192.168.1.25", 0],
        ["::1", 4],
        ["::ffff:192.168.1.25", 2],
        ["2001:db8::42", 4],
        [undefined, 5],
    ] satisfies [string | undefined, number][]) {
        for (let attempt = 0; attempt < 2; attempt++) {
            const socket = connection();
            socket.remoteAddress = address;
            workers[index].emit("message", "sticky-session:ready");
            server.emit("connection", socket);
            assert.equal(workers[index].sent.at(-1)?.[1], socket);
        }
    }
});

test("replaces a failed worker in its original slot and preserves queued connections", async t => {
    const { manager, server, workers, registered } = setup(t);
    await manager.start(4321);
    const socket = connection("1");
    server.emit("connection", socket);
    workers[1].exit();
    assert.equal(workers.length, 3);
    assert.deepEqual(registered[2], [workers[2], 1]);
    workers[1].emit("message", "sticky-session:ready");
    assert.equal(workers[2].sent.length, 0);
    workers[2].emit("message", "sticky-session:ready");
    assert.deepEqual(workers[2].sent, [[{ type: "sticky-session:connection", head: "" }, socket]]);
});

test("close releases pending connections and stops workers without respawning", async t => {
    const { manager, server, workers } = setup(t);
    await manager.start(4321);
    const socket = connection("0");
    server.emit("connection", socket);
    const closing = manager.close();
    assert.equal(manager.close(), closing);
    await closing;
    assert.equal(server.closed, true);
    assert.equal(socket.destroyed, true);
    assert.equal(manager.sticky.pendingConnectionCount, 0);
    assert.equal(manager.workers.size, 0);
    assert.equal(workers.length, 2);
    for (const worker of workers) {
        assert.deepEqual(worker.signals, ["SIGTERM"]);
        assert.equal(worker.listenerCount("exit"), 0);
        assert.equal(worker.listenerCount("message"), 0);
        assert.equal(worker.listenerCount("disconnect"), 0);
    }
    const late = connection("0");
    server.emit("connection", late);
    assert.equal(late.destroyed, true);
    await assert.rejects(manager.start(4321), /closed/);
});

test("close waits for worker exit and force stops workers after the configured grace period", async t => {
    const { manager, workers } = setup(t);
    await manager.start(4321);
    workers[0].exitOnTerminate = false;
    t.mock.timers.enable({ apis: ["setTimeout"] });
    let stopped = false;
    const closing = manager.close().then(() => {
        stopped = true;
    });
    await Promise.resolve();
    assert.equal(stopped, false);
    t.mock.timers.tick(49);
    assert.deepEqual(workers[0].signals, ["SIGTERM"]);
    t.mock.timers.tick(1);
    await closing;
    assert.deepEqual(workers[0].signals, ["SIGTERM", "SIGKILL"]);
    assert.deepEqual(workers[1].signals, ["SIGTERM"]);
    assert.equal(workers.length, 2);
});

test("closes a connection and reports invalid routing decisions", async t => {
    const { manager, server, errors } = setup(t, { selectWorker: () => 8 });
    await manager.start(4321);
    const socket = connection();
    server.emit("connection", socket);
    assert.equal(socket.destroyed, true);
    assert.match(errors[0].message, /not registered/);
});

test("failed application registration closes the listener and all spawned workers", async t => {
    const failure = new Error("registration failed");
    const { manager, server, workers } = setup(t, {
        onWorker() {
            throw failure;
        },
    });
    await assert.rejects(manager.start(4321), error => error === failure);
    assert.equal(server.closed, true);
    assert.equal(workers.length, 1);
    assert.deepEqual(workers[0].signals, ["SIGTERM"]);
});

test("a listen failure closes the manager without forking workers", async t => {
    const { manager, server, workers } = setup(t);
    const failure = new Error("address in use");
    server.listen = () => queueMicrotask(() => server.emit("error", failure));
    await assert.rejects(manager.start(4321), error => error === failure);
    assert.equal(server.closed, true);
    assert.equal(workers.length, 0);
    assert.equal(server.listenerCount("error"), 0);
    assert.equal(server.listenerCount("listening"), 0);
    assert.equal(server.listenerCount("close"), 0);
});

test("close during startup settles start and never creates workers", async t => {
    const { manager, server, workers } = setup(t);
    server.listen = () => {};
    const starting = assert.rejects(manager.start(4321), /closed/);
    await manager.close();
    await starting;
    assert.equal(workers.length, 0);
    assert.equal(server.listenerCount("error"), 0);
    assert.equal(server.listenerCount("listening"), 0);
    assert.equal(server.listenerCount("close"), 0);
});

test("close before start is safe and prevents subsequent startup", async t => {
    const { manager, workers } = setup(t);
    await manager.close();
    await assert.rejects(manager.start(4321), /closed/);
    assert.equal(workers.length, 0);
});

test("an application close during worker registration prevents further forks", async t => {
    let manager!: Primary;
    const fixture = setup(t, {
        onWorker() {
            manager.close();
        },
    });
    manager = fixture.manager;
    await assert.rejects(manager.start(4321), /closed/);
    assert.equal(fixture.workers.length, 1);
    assert.equal(fixture.workers[0].dead, true);
});

test("close remains idempotent when an application exit listener calls it again", async t => {
    const { manager, workers } = setup(t);
    await manager.start(4321);
    let reentrant: Promise<void> | undefined;
    workers[0].once("exit", () => {
        reentrant = manager.close();
    });
    const closing = manager.close();
    await closing;
    assert.equal(reentrant, closing);
    assert.deepEqual(workers[0].signals, ["SIGTERM"]);
    assert.deepEqual(workers[1].signals, ["SIGTERM"]);
});

test("a server close failure still waits for all workers to exit", async t => {
    const { manager, server, workers } = setup(t);
    await manager.start(4321);
    const failure = new Error("server close failed");
    server.close = callback => callback(failure);
    workers[0].exitOnTerminate = false;
    let settled = false;
    const closing = manager.close();
    const checked = assert.rejects(closing, error => {
        settled = true;
        return error === failure;
    });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(settled, false);
    workers[0].exit();
    await checked;
    assert.equal(manager.workers.size, 0);
});

test("routes connections accepted elsewhere with their head when it owns no listener", async t => {
    let listened = false;
    const { manager, workers } = setup(t);
    t.mock.method(net, "createServer", () => {
        listened = true;
    });
    await manager.start(undefined);
    assert.equal(listened, false);
    assert.equal(workers.length, 2);
    const socket = connection("1");
    manager.route(socket, Buffer.from("hello"));
    workers[1].emit("message", "sticky-session:ready");
    assert.deepEqual(workers[1].sent, [
        [{ type: "sticky-session:connection", head: Buffer.from("hello").toString("base64") }, socket],
    ]);
    await manager.close();
    const late = connection("1");
    manager.route(late);
    assert.equal(late.destroyed, true);
});
