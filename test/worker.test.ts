import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { Socket } from "node:net";
import test from "node:test";
import type { TestContext } from "node:test";
import Worker from "../worker.ts";
import type { WorkerOptions } from "../worker.ts";

const CONNECTION = "sticky-session:connection";
const READY = "sticky-session:ready";

class FakeConnection extends EventEmitter {
    destroyed = false;
    resumes = 0;

    resume() {
        this.resumes++;
    }

    destroy() {
        if (this.destroyed) return;
        this.destroyed = true;
        this.emit("close");
    }
}

function fakeConnection() {
    return new FakeConnection() as FakeConnection & Socket;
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

function mockProcess(t: TestContext) {
    const sent: unknown[] = [];
    const listeners = new Set(process.listeners("message"));
    const originalSend = process.send;
    process.send = ((message: unknown) => sent.push(message)) as unknown as typeof process.send;
    t.after(() => {
        if (originalSend === undefined) delete process.send;
        else process.send = originalSend;
        for (const listener of process.listeners("message")) {
            if (!listeners.has(listener)) process.off("message", listener);
        }
    });
    return sent;
}

function createWorker(overrides: Partial<WorkerOptions> = {}) {
    return new Worker({
        logger: fakeLog(),
        maxPendingConnections: 10,
        pendingConnectionTimeoutMs: 1000,
        shutdownTimeoutMs: 50,
        ...overrides,
    });
}

function handoff(connection: Socket) {
    process.emit("message", { type: CONNECTION, head: "" }, connection);
}

const tick = () => new Promise(resolve => setImmediate(resolve));

test("listens on IPC before the factory and announces ready only after a handler resolves", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    let release!: (handler: unknown) => void;
    t.after(() => worker.close());

    const started = worker.start(
        () =>
            new Promise(resolve => {
                release = resolve;
            }),
    );
    await tick();

    const early = fakeConnection();
    handoff(early);

    assert.equal(early.destroyed, true);
    assert.deepEqual(sent, []);
    assert.equal(worker.handler, null);

    release(() => {});
    await started;

    assert.equal(typeof worker.handler, "function");
    assert.deepEqual(sent, [READY]);
});

test("tracks the connection and resumes it after a synchronous handler returns", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    const handled: Socket[] = [];
    t.after(() => worker.close());

    await worker.start(async () => (connection: FakeConnection & Socket) => {
        assert.equal(connection.destroyed, false);
        assert.equal(connection.resumes, 0);
        handled.push(connection);
    });

    const connection = fakeConnection();
    handoff(connection);

    assert.deepEqual(handled, [connection]);
    assert.equal(worker.connections.has(connection), true);
    assert.equal(connection.resumes, 1);
    assert.equal(connection.destroyed, false);
    assert.deepEqual(sent, [READY, READY]);

    connection.destroy();

    assert.equal(worker.connections.has(connection), false);
});

test("waits for an asynchronous handler before resuming the connection", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    let release!: () => void;
    t.after(() => worker.close());

    await worker.start(
        async () => () =>
            new Promise<void>(resolve => {
                release = resolve;
            }),
    );

    const connection = fakeConnection();
    handoff(connection);

    assert.equal(connection.resumes, 0);
    assert.deepEqual(sent, [READY, READY]);

    release();
    await tick();

    assert.equal(connection.resumes, 1);
    assert.equal(connection.destroyed, false);

    connection.destroy();

    assert.equal(worker.connections.size, 0);
});

test("destroys the socket and emits an error when a synchronous handler throws", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    const failure = new Error("sync handler failed");
    const errors: unknown[] = [];
    let handled = 0;
    t.after(() => worker.close());

    await worker.start(async () => () => {
        handled++;
        if (handled === 1) throw failure;
    });
    worker.on("error", error => errors.push(error));

    const failed = fakeConnection();
    handoff(failed);

    assert.deepEqual(sent, [READY, READY]);
    await tick();
    assert.deepEqual(errors, [failure]);
    assert.equal(failed.destroyed, true);
    assert.equal(failed.resumes, 0);

    const next = fakeConnection();
    handoff(next);

    assert.equal(handled, 2);
    assert.equal(next.destroyed, false);
    assert.equal(next.resumes, 1);

    next.destroy();
});

test("destroys the socket and emits an error when an asynchronous handler rejects", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    const failure = new Error("async handler failed");
    const errors: unknown[] = [];
    t.after(() => worker.close());

    await worker.start(async () => () => Promise.reject(failure));
    worker.on("error", error => errors.push(error));

    const connection = fakeConnection();
    handoff(connection);

    assert.deepEqual(sent, [READY, READY]);
    assert.equal(connection.resumes, 0);

    await tick();

    assert.deepEqual(errors, [failure]);
    assert.equal(connection.destroyed, true);
    assert.equal(connection.resumes, 0);
});

test("reports handler failures after acknowledging IPC without swallowing listener errors", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    const failure = new Error("sync handler failed");
    const listenerFailure = new Error("listener failed");
    const scheduled: (() => void)[] = [];
    t.mock.method(globalThis, "queueMicrotask", (callback: () => void) => scheduled.push(callback));
    t.after(() => worker.close());

    await worker.start(async () => () => {
        throw failure;
    });

    const unhandled = fakeConnection();
    handoff(unhandled);

    assert.equal(unhandled.destroyed, true);
    assert.deepEqual(sent, [READY, READY]);
    assert.throws(scheduled.shift()!, error => error === failure);

    worker.on("error", () => {
        throw listenerFailure;
    });
    const listened = fakeConnection();
    handoff(listened);

    assert.equal(listened.destroyed, true);
    assert.deepEqual(sent, [READY, READY, READY]);
    assert.throws(scheduled.shift()!, error => error === listenerFailure);
});

test("rejects when the factory does not resolve a handler function", async t => {
    const sent = mockProcess(t);
    const listeners = process.listenerCount("message");
    const worker = createWorker();
    t.after(() => worker.close());

    await assert.rejects(
        worker.start(async () => "not a handler"),
        /must resolve a handler function/,
    );

    assert.equal(worker.handler, null);
    assert.deepEqual(sent, []);

    await worker.close();

    assert.equal(process.listenerCount("message"), listeners);
});

test("rejects with the factory failure and releases the IPC listener on close", async t => {
    const sent = mockProcess(t);
    const listeners = process.listenerCount("message");
    const worker = createWorker();
    const failure = new Error("factory failed");
    t.after(() => worker.close());

    await assert.rejects(
        worker.start(async () => {
            throw failure;
        }),
        error => error === failure,
    );

    assert.equal(worker.handler, null);
    assert.deepEqual(sent, []);

    await worker.close();

    assert.equal(process.listenerCount("message"), listeners);
});

test("close during a pending factory rejects start and never announces ready", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    const handled: Socket[] = [];
    let release!: (handler: unknown) => void;
    t.after(() => worker.close());

    const started = worker.start(
        () =>
            new Promise(resolve => {
                release = resolve;
            }),
    );
    await tick();

    const closed = worker.close();
    release((connection: Socket) => handled.push(connection));

    await assert.rejects(started, /ClusterX worker is closed/);
    await closed;

    handoff(fakeConnection());

    assert.deepEqual(handled, []);
    assert.equal(worker.handler, null);
    assert.deepEqual(sent, []);
});

test("close during a pending factory that later fails still resolves close", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    const failure = new Error("late factory failure");
    let rejectFactory!: (reason: unknown) => void;
    t.after(() => worker.close());

    const started = worker.start(
        () =>
            new Promise((resolve, reject) => {
                rejectFactory = reject;
            }),
    );
    await tick();

    const closed = worker.close();
    rejectFactory(failure);

    await assert.rejects(started, error => error === failure);
    await closed;

    assert.deepEqual(sent, []);
});

test("waits for accepted sockets and destroys the leftovers at the shutdown deadline", async t => {
    const sent = mockProcess(t);
    const worker = createWorker({ shutdownTimeoutMs: 20 });
    t.after(() => worker.close());

    await worker.start(async () => () => {});
    t.mock.timers.enable({ apis: ["setTimeout"] });

    const connection = fakeConnection();
    handoff(connection);

    assert.equal(connection.resumes, 1);

    const closed = worker.close();

    handoff(fakeConnection());

    assert.equal(connection.destroyed, false);

    await tick();
    t.mock.timers.tick(19);
    assert.equal(connection.destroyed, false);
    t.mock.timers.tick(1);
    await closed;

    assert.equal(connection.destroyed, true);
    assert.equal(worker.connections.size, 0);
    assert.equal(worker.handler, null);
    assert.deepEqual(sent, [READY, READY]);
});

test("a handler completing after shutdown neither resumes sockets nor reports late errors", async t => {
    mockProcess(t);
    const worker = createWorker({ shutdownTimeoutMs: 20 });
    const errors: unknown[] = [];
    const pending: { resolve: (value?: unknown) => void; reject: (reason: unknown) => void }[] = [];
    worker.on("error", error => errors.push(error));
    await worker.start(async () => () => new Promise((resolve, reject) => pending.push({ resolve, reject })));
    t.mock.timers.enable({ apis: ["setTimeout"] });
    const first = fakeConnection(),
        second = fakeConnection();
    handoff(first);
    handoff(second);
    const closing = worker.close();
    await tick();
    t.mock.timers.tick(20);
    await closing;
    pending[0].resolve();
    pending[1].reject(new Error("late handler rejection"));
    await tick();
    assert.equal(first.destroyed, true);
    assert.equal(second.destroyed, true);
    assert.equal(first.resumes, 0);
    assert.equal(second.resumes, 0);
    assert.deepEqual(errors, []);
});

test("arms no shutdown timer while close has no accepted sockets", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    t.after(() => worker.close());

    await worker.start(async () => () => {});

    const arm = t.mock.method(globalThis, "setTimeout");
    await worker.close();

    assert.equal(arm.mock.callCount(), 0);
    assert.deepEqual(sent, [READY]);
});

test("clears the shutdown deadline when accepted sockets close on their own", async t => {
    const sent = mockProcess(t);
    const worker = createWorker({ shutdownTimeoutMs: 10_000 });
    t.after(() => worker.close());

    await worker.start(async () => () => {});

    const connection = fakeConnection();
    handoff(connection);

    const arm = t.mock.method(globalThis, "setTimeout");
    const clear = t.mock.method(globalThis, "clearTimeout");
    const closed = worker.close();

    await tick();

    assert.equal(arm.mock.callCount(), 1);
    assert.equal(connection.destroyed, false);

    connection.destroy();
    await closed;

    assert.equal(clear.mock.callCount(), 1);
    assert.equal(worker.connections.size, 0);
    assert.equal(connection.destroyed, true);
    assert.deepEqual(sent, [READY, READY]);
});

test("close is idempotent, releases the handler and detaches the IPC listener", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    t.after(() => worker.close());

    await worker.start(async () => () => {});
    const listeners = process.listenerCount("message");

    const first = worker.close();
    const second = worker.close();

    assert.equal(first, second);
    assert.equal(worker.closed, true);
    assert.equal(process.listenerCount("message"), listeners - 1);

    await Promise.all([first, second]);

    assert.equal(worker.handler, null);
    assert.deepEqual(sent, [READY]);
});

test("rejects repeated start and start after close", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    let calls = 0;
    const factory = async () => {
        calls++;
        return () => {};
    };
    t.after(() => worker.close());

    const started = worker.start(factory);

    await assert.rejects(worker.start(factory), /already started/);

    await started;
    const closed = worker.close();

    await assert.rejects(worker.start(factory), /ClusterX worker is closed/);
    await closed;

    assert.equal(calls, 1);
    assert.deepEqual(sent, [READY]);
});

test("puts bytes the sender already read back on the stream and leaves the flow to the handler", async t => {
    const sent = mockProcess(t);
    const worker = createWorker();
    const unshifted: Buffer[] = [];
    t.after(() => worker.close());

    await worker.start(async () => (_connection: Socket) => {
        assert.deepEqual(unshifted, [Buffer.from("hello")]);
    });

    const connection = fakeConnection();
    connection.unshift = chunk => unshifted.push(chunk);
    process.emit("message", { type: CONNECTION, head: Buffer.from("hello").toString("base64") }, connection);

    assert.equal(unshifted.length, 1);
    assert.equal(connection.resumes, 0);
    assert.deepEqual(sent, [READY, READY]);
});
