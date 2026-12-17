import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { Socket } from "node:net";
import test from "node:test";
import { StickyCluster } from "../index.ts";
import type { ConnectionMessage, StickyClusterOptions, StickyWorker } from "../index.ts";

type SendCallback = (error?: Error | null) => void;

class FakeConnection extends EventEmitter {
    destroyed = false;

    destroy() {
        this.destroyed = true;
    }
}

function fakeConnection() {
    return new FakeConnection() as FakeConnection & Socket;
}

class FakeProcess extends EventEmitter {
    messages: unknown[] = [];
    onSend: ((message: unknown) => void) | null = null;

    send(message: unknown) {
        this.messages.push(message);
        this.onSend?.(message);
    }
}

class FakeWorker extends EventEmitter {
    sent: [ConnectionMessage, Socket][] = [];

    send(message: ConnectionMessage, connection: Socket, callback: SendCallback) {
        this.sent.push([message, connection]);
        callback();
    }
}

function fakeLog() {
    return {
        errors: [] as unknown[][],
        warnings: [] as unknown[][],
        error(...args: unknown[]) {
            this.errors.push(args);
        },
        warn(...args: unknown[]) {
            this.warnings.push(args);
        },
    };
}

function createSticky(logger = fakeLog(), overrides: Partial<StickyClusterOptions> = {}) {
    return new StickyCluster({
        logger,
        maxPendingConnections: 10,
        pendingConnectionTimeoutMs: 1000,
        ...overrides,
    });
}

test("uses console when no logger is supplied and still enforces the queue limit", t => {
    const warn = t.mock.method(console, "warn", () => {});
    const sticky = new StickyCluster({ maxPendingConnections: 1, pendingConnectionTimeoutMs: 1000 });
    const worker = new FakeWorker();
    const queued = fakeConnection();
    const rejected = fakeConnection();
    sticky.registerWorker(0, worker);
    t.after(() => sticky.close());
    sticky.route(0, queued);
    sticky.route(0, rejected);
    assert.equal(queued.destroyed, false);
    assert.equal(rejected.destroyed, true);
    assert.equal(warn.mock.callCount(), 1);
});

test("announces ready only after installing the final connection handler", () => {
    const processRef = new FakeProcess();
    const connection = fakeConnection();
    const accepted: Socket[] = [];
    const log = fakeLog();
    const sticky = createSticky(log).listen(processRef);

    assert.deepEqual(processRef.messages, []);

    processRef.onSend = message => {
        assert.equal(message, "sticky-session:ready");
        processRef.onSend = null;
        processRef.emit("message", { type: "sticky-session:connection", head: "" }, connection);
    };
    sticky.ready(acceptedConnection => accepted.push(acceptedConnection));

    assert.deepEqual(processRef.messages, ["sticky-session:ready", "sticky-session:ready"]);
    assert.deepEqual(accepted, [connection]);
    assert.deepEqual(log.errors, []);
});

test("drains one connection per worker receipt without flooding the shared IPC channel", () => {
    const firstConnection = fakeConnection();
    const secondConnection = fakeConnection();
    const worker = new FakeWorker();
    const sticky = createSticky();

    sticky.registerWorker(5, worker);
    sticky.route(5, firstConnection);
    sticky.route(5, secondConnection);

    assert.deepEqual(worker.sent, []);
    assert.equal(sticky.pendingConnectionCount, 2);

    worker.emit("message", "sticky-session:ready");

    assert.deepEqual(worker.sent, [[{ type: "sticky-session:connection", head: "" }, firstConnection]]);
    assert.equal(sticky.pendingConnectionCount, 1);

    worker.emit("message", "sticky-session:ready");

    assert.deepEqual(worker.sent, [
        [{ type: "sticky-session:connection", head: "" }, firstConnection],
        [{ type: "sticky-session:connection", head: "" }, secondConnection],
    ]);
    assert.equal(sticky.pendingConnectionCount, 0);
    assert.equal(worker.listenerCount("message"), 1);
    assert.equal(firstConnection.listenerCount("close"), 0);
    assert.equal(secondConnection.listenerCount("close"), 0);
});

test("bounds connections arriving while an already started worker is busy", () => {
    const worker = new FakeWorker(),
        sticky = createSticky(fakeLog(), { maxPendingConnections: 1 });
    const first = fakeConnection(),
        queued = fakeConnection(),
        overflow = fakeConnection();
    sticky.registerWorker(0, worker);
    worker.emit("message", "sticky-session:ready");
    sticky.route(0, first);
    sticky.route(0, queued);
    sticky.route(0, overflow);
    assert.equal(worker.sent.length, 1);
    assert.equal(sticky.pendingConnectionCount, 1);
    assert.equal(overflow.destroyed, true);
    worker.emit("message", "sticky-session:ready");
    assert.equal(worker.sent[1][1], queued);
    assert.equal(sticky.pendingConnectionCount, 0);
});

test("expires queued connections behind a busy worker without sending them", t => {
    t.mock.timers.enable({ apis: ["setTimeout"] });
    const worker = new FakeWorker(),
        sticky = createSticky();
    const first = fakeConnection(),
        queued = fakeConnection();
    sticky.registerWorker(0, worker);
    worker.emit("message", "sticky-session:ready");
    sticky.route(0, first);
    sticky.route(0, queued);
    t.mock.timers.tick(1000);
    assert.equal(queued.destroyed, true);
    worker.emit("message", "sticky-session:ready");
    assert.equal(worker.sent.length, 1);
    assert.equal(sticky.pendingConnectionCount, 0);
});

test("replacement worker receives pending connections but old receipts cannot drain its queue", () => {
    const old = new FakeWorker(),
        replacement = new FakeWorker(),
        sticky = createSticky();
    const first = fakeConnection(),
        queued = fakeConnection();
    sticky.registerWorker(0, old);
    old.emit("message", "sticky-session:ready");
    sticky.route(0, first);
    sticky.route(0, queued);
    old.emit("exit");
    assert.equal(old.listenerCount("message"), 0);
    sticky.registerWorker(0, replacement);
    old.emit("message", "sticky-session:ready");
    assert.equal(replacement.sent.length, 0);
    replacement.emit("message", "sticky-session:ready");
    assert.equal(replacement.sent[0][1], queued);
    assert.equal(sticky.pendingConnectionCount, 0);
});

test("acknowledges a missing transferred handle so the parent queue can continue", () => {
    const process = new FakeProcess(),
        sticky = createSticky().listen(process);
    sticky.ready(() => assert.fail("missing handle must not be accepted"));
    process.emit("message", { type: "sticky-session:connection", head: "" }, undefined);
    assert.deepEqual(process.messages, ["sticky-session:ready", "sticky-session:ready"]);
});

test("a failed handoff returns the credit and drains the next connection", async () => {
    const worker = new FakeWorker(),
        sticky = createSticky();
    const failed = fakeConnection(),
        queued = fakeConnection();
    let fail!: SendCallback;
    worker.send = (message, connection, callback) => {
        worker.sent.push([message, connection]);
        if (connection === failed) fail = callback;
        else callback();
    };
    sticky.registerWorker(0, worker);
    worker.emit("message", "sticky-session:ready");
    sticky.route(0, failed);
    sticky.route(0, queued);
    fail(new Error("handle send failed"));
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(failed.destroyed, true);
    assert.equal(worker.sent[1][1], queued);
    assert.equal(sticky.pendingConnectionCount, 0);
});

test("a late failed handoff cannot mark a replacement worker ready", async () => {
    const old = new FakeWorker(),
        replacement = new FakeWorker(),
        sticky = createSticky();
    const failed = fakeConnection(),
        queued = fakeConnection();
    let fail!: SendCallback;
    old.send = (message, connection, callback) => {
        fail = callback;
    };
    sticky.registerWorker(0, old);
    old.emit("message", "sticky-session:ready");
    sticky.route(0, failed);
    sticky.route(0, queued);
    fail(new Error("old worker failed"));
    old.emit("exit");
    sticky.registerWorker(0, replacement);
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(replacement.sent.length, 0);
    replacement.emit("message", "sticky-session:ready");
    assert.equal(replacement.sent[0][1], queued);
});

test("IPC disconnect preserves queued connections before the old worker exits", async () => {
    const old = new FakeWorker(),
        replacement = new FakeWorker(),
        sticky = createSticky();
    const failed = fakeConnection(),
        queued = fakeConnection();
    let fail!: SendCallback;
    old.send = (message, connection, callback) => {
        old.sent.push([message, connection]);
        fail = callback;
    };
    sticky.registerWorker(0, old);
    old.emit("message", "sticky-session:ready");
    sticky.route(0, failed);
    sticky.route(0, queued);
    old.emit("disconnect");
    fail(new Error("IPC disconnected"));
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(old.sent.length, 1);
    assert.equal(queued.destroyed, false);
    assert.equal(sticky.pendingConnectionCount, 1);
    old.emit("exit");
    sticky.registerWorker(0, replacement);
    replacement.emit("message", "sticky-session:ready");
    assert.equal(replacement.sent[0][1], queued);
});

test("rejects connections beyond the configured parent queue limit", () => {
    const firstConnection = fakeConnection();
    const rejectedConnection = fakeConnection();
    const worker = new FakeWorker();
    const log = fakeLog();
    const sticky = createSticky(log, { maxPendingConnections: 1 });

    sticky.registerWorker(2, worker);
    sticky.route(2, firstConnection);
    sticky.route(2, rejectedConnection);

    assert.equal(firstConnection.destroyed, false);
    assert.equal(rejectedConnection.destroyed, true);
    assert.equal(sticky.pendingConnectionCount, 1);
    assert.deepEqual(log.warnings, [["sticky connection queue full", 2]]);

    worker.emit("message", "sticky-session:ready");
    assert.equal(sticky.pendingConnectionCount, 0);
});

test("expires connections waiting for a worker", t => {
    t.mock.timers.enable({ apis: ["setTimeout"] });

    const connection = fakeConnection();
    const worker = new FakeWorker();
    const log = fakeLog();
    const sticky = createSticky(log, { pendingConnectionTimeoutMs: 25 });

    sticky.registerWorker(3, worker);
    sticky.route(3, connection);

    t.mock.timers.tick(24);
    assert.equal(connection.destroyed, false);
    assert.equal(sticky.pendingConnectionCount, 1);

    t.mock.timers.tick(1);
    assert.equal(connection.destroyed, true);
    assert.equal(sticky.pendingConnectionCount, 0);
    assert.deepEqual(log.warnings, [["sticky connection queue timeout", 3]]);
});

test("validates pending connection policy at construction", () => {
    assert.throws(
        () =>
            new StickyCluster({
                logger: fakeLog(),
                maxPendingConnections: 0,
                pendingConnectionTimeoutMs: 1000,
            }),
        /maxPendingConnections must be a positive integer/,
    );
    assert.throws(
        () =>
            new StickyCluster({
                logger: fakeLog(),
                maxPendingConnections: 10,
                pendingConnectionTimeoutMs: null as unknown as number,
            }),
        /pendingConnectionTimeoutMs must be a positive integer/,
    );
});

test("destroys a connection when dispatch to the worker fails", () => {
    const connection = fakeConnection();
    const dispatchError = new Error("worker unavailable");
    const log = fakeLog();
    const worker: Pick<StickyWorker, "send"> = {
        send(message, sentConnection, callback) {
            assert.deepEqual(message, { type: "sticky-session:connection", head: "" });
            assert.equal(sentConnection, connection);
            callback(dispatchError);
        },
    };

    createSticky(log).send(worker, connection, Buffer.alloc(0));

    assert.equal(connection.destroyed, true);
    assert.deepEqual(log.errors, [["sticky connection dispatch", dispatchError]]);
});

test("destroys a connection when dispatch throws synchronously", () => {
    const connection = fakeConnection();
    const dispatchError = new Error("IPC channel closed");
    const log = fakeLog();
    const worker: Pick<StickyWorker, "send"> = {
        send() {
            throw dispatchError;
        },
    };

    createSticky(log).send(worker, connection, Buffer.alloc(0));

    assert.equal(connection.destroyed, true);
    assert.deepEqual(log.errors, [["sticky connection dispatch", dispatchError]]);
});

test("handles connection errors and logs unexpected ones", () => {
    const connection = fakeConnection();
    const log = fakeLog();
    const worker: Pick<StickyWorker, "send"> = {
        send(message, sentConnection, callback) {
            callback();
        },
    };
    const unexpectedError = Object.assign(new Error("broken pipe"), { code: "EPIPE" });

    createSticky(log).send(worker, connection, Buffer.alloc(0));
    connection.emit("error", unexpectedError);

    assert.deepEqual(log.errors, [["sticky connection", unexpectedError]]);
});

test("close destroys queued connections without touching handles already delivered", t => {
    t.mock.timers.enable({ apis: ["setTimeout"] });

    const processRef = new FakeProcess();
    const worker = new FakeWorker();
    const accepted = fakeConnection();
    const delivered = fakeConnection();
    const queued = fakeConnection();
    const log = fakeLog();
    const sticky = createSticky(log).listen(processRef);

    sticky.ready(() => {});
    sticky.registerWorker(0, worker);
    worker.emit("message", "sticky-session:ready");
    processRef.emit("message", { type: "sticky-session:connection", head: "" }, accepted);
    sticky.route(0, delivered);
    sticky.route(0, queued);

    assert.equal(sticky.pendingConnectionCount, 1);

    sticky.close();

    assert.equal(accepted.destroyed, false);
    assert.equal(delivered.destroyed, false);
    assert.equal(queued.destroyed, true);
    assert.equal(queued.listenerCount("close"), 0);
    assert.equal(sticky.pendingConnectionCount, 0);

    t.mock.timers.tick(1000);

    assert.equal(queued.destroyed, true);
    assert.equal(sticky.pendingConnectionCount, 0);
    assert.deepEqual(log.warnings, []);
});

test("close detaches the process listener and every worker listener, including replaced ones", () => {
    const processRef = new FakeProcess();
    const old = new FakeWorker();
    const replacement = new FakeWorker();
    const sticky = createSticky().listen(processRef);

    sticky.registerWorker(0, old);
    sticky.registerWorker(0, replacement);

    assert.equal(processRef.listenerCount("message"), 1);
    assert.equal(old.listenerCount("message"), 1);
    assert.equal(replacement.listenerCount("message"), 1);

    sticky.close();

    for (const worker of [old, replacement]) {
        assert.equal(worker.listenerCount("message"), 0);
        assert.equal(worker.listenerCount("disconnect"), 0);
        assert.equal(worker.listenerCount("exit"), 0);
    }
    assert.equal(processRef.listenerCount("message"), 0);
});

test("close after a disconnect retires the pending exit listener, including replaced workers", () => {
    const old = new FakeWorker();
    const replacement = new FakeWorker();
    const sticky = createSticky();

    sticky.registerWorker(0, old);
    sticky.registerWorker(0, replacement);
    replacement.emit("disconnect");

    assert.equal(replacement.listenerCount("message"), 0);
    assert.equal(replacement.listenerCount("exit"), 1);
    assert.equal(old.listenerCount("exit"), 1);

    sticky.close();

    for (const worker of [old, replacement]) {
        assert.equal(worker.listenerCount("message"), 0);
        assert.equal(worker.listenerCount("disconnect"), 0);
        assert.equal(worker.listenerCount("exit"), 0);
    }
});

test("close is idempotent and safe without listeners or workers", () => {
    const worker = new FakeWorker();
    const queued = fakeConnection();

    createSticky().close();

    const sticky = createSticky();
    sticky.registerWorker(0, worker);
    sticky.route(0, queued);
    sticky.close();
    sticky.close();

    assert.equal(queued.destroyed, true);
    assert.equal(worker.listenerCount("message"), 0);
    assert.equal(sticky.pendingConnectionCount, 0);
});

test("a closed cluster rejects worker, route, listen and ready operations", () => {
    const processRef = new FakeProcess();
    const sticky = createSticky().listen(processRef);

    sticky.ready(() => {});
    sticky.registerWorker(0, new FakeWorker());
    sticky.close();

    assert.throws(() => sticky.registerWorker(1, new FakeWorker()), /sticky cluster is closed/);
    assert.throws(() => sticky.route(0, fakeConnection()), /sticky cluster is closed/);
    assert.throws(() => sticky.listen(new FakeProcess()), /sticky cluster is closed/);
    assert.throws(() => sticky.ready(() => {}), /sticky cluster is closed/);
});

test("a late handoff callback after close neither drains nor reopens the queue", async t => {
    const worker = new FakeWorker();
    const sticky = createSticky();
    const delivered = fakeConnection();
    const queued = fakeConnection();
    let fail!: SendCallback;

    worker.send = (message, connection, callback) => {
        worker.sent.push([message, connection]);
        if (connection === delivered) fail = callback;
        else callback();
    };

    sticky.registerWorker(0, worker);
    worker.emit("message", "sticky-session:ready");
    sticky.route(0, delivered);
    sticky.route(0, queued);

    const drain = t.mock.method(sticky, "drain");
    sticky.close();
    fail(new Error("late handoff failure"));
    await new Promise(resolve => setImmediate(resolve));

    worker.emit("message", "sticky-session:ready");

    assert.equal(queued.destroyed, true);
    assert.equal(drain.mock.callCount(), 0);
    assert.equal(worker.sent.length, 1);
    assert.equal(sticky.pendingConnectionCount, 0);
});
