import assert from "node:assert/strict";
import cluster from "node:cluster";
import type { Worker as ClusterWorker } from "node:cluster";
import type { Socket } from "node:net";
import test from "node:test";
import type { TestContext } from "node:test";
import ClusterX from "../cluster-x.ts";
import IndexClusterX, { ClusterX as NamedClusterX } from "../index.ts";
import type { ClusterXOptions } from "../index.ts";
import Primary from "../primary.ts";
import Worker from "../worker.ts";

// Opaque stand-ins: these tests only check that the values pass through unchanged.
const child = "child" as unknown as ClusterWorker;
const socket = "socket" as unknown as Socket;
const head = "head" as unknown as Buffer;

function fakeLogger() {
    return {
        warnings: [] as unknown[][],
        errors: [] as unknown[][],
        warn(...args: unknown[]) {
            this.warnings.push(args);
        },
        error(...args: unknown[]) {
            this.errors.push(args);
        },
    };
}

// Node 22 has no t.mock.property, so the role flag is patched by descriptor and restored per test.
function stubPrimary(t: TestContext, isPrimary: boolean) {
    const descriptor = Object.getOwnPropertyDescriptor(cluster, "isPrimary")!;
    Object.defineProperty(cluster, "isPrimary", { value: isPrimary, configurable: true });
    t.after(() => Object.defineProperty(cluster, "isPrimary", descriptor));
}

function options(overrides: Partial<ClusterXOptions> = {}): ClusterXOptions {
    return {
        logger: fakeLogger(),
        port: 4444,
        workers: 2,
        maxPendingConnections: 10,
        pendingConnectionTimeoutMs: 1000,
        shutdownTimeoutMs: 50,
        primary: {},
        worker: { start: async () => () => {} },
        ...overrides,
    };
}

function unselectedHook(): never {
    assert.fail("a hook from the unselected role must not run");
}

test("exposes one ClusterX class through the default and named entry points", () => {
    assert.equal(ClusterX.name, "ClusterX");
    assert.equal(NamedClusterX, ClusterX);
    assert.equal(IndexClusterX, ClusterX);
});

test("primary runs the init hook before the runtime and wires the worker hook", async t => {
    stubPrimary(t, true);
    const order: unknown[] = [];
    const registered: [unknown, number][] = [];
    t.mock.method(Primary.prototype, "start", async function (this: Primary, port?: number) {
        order.push(["runtimeStart", port]);
        this.onWorker(child, 0);
        return this;
    });
    t.mock.method(Primary.prototype, "close", async function () {
        order.push(["runtimeClose"]);
    });
    const clusterx = new ClusterX(
        options({
            primary: {
                start: () => {
                    order.push(["hookStart"]);
                },
                onWorker: (child, index) => registered.push([child, index]),
                close: () => {
                    order.push(["hookClose"]);
                },
            },
            worker: { start: unselectedHook, close: unselectedHook },
        }),
    );

    assert.equal(clusterx.role, "primary");
    assert.equal(await clusterx.start(), clusterx);
    assert.deepEqual(order, [["hookStart"], ["runtimeStart", 4444]]);
    assert.deepEqual(registered, [["child", 0]]);
});

test("close is idempotent and lets the primary runtime close before the hook", async t => {
    stubPrimary(t, true);
    const order: unknown[] = [];
    t.mock.method(Primary.prototype, "start", async function (this: Primary) {
        return this;
    });
    t.mock.method(Primary.prototype, "close", async function () {
        await Promise.resolve();
        order.push("runtimeClose");
    });
    const clusterx = new ClusterX(
        options({
            primary: {
                start: () => {},
                close: () => {
                    order.push("hookClose");
                },
            },
            worker: { start: unselectedHook, close: unselectedHook },
        }),
    );

    await clusterx.start();
    const closing = clusterx.close();
    assert.equal(clusterx.close(), closing);
    await closing;
    assert.deepEqual(order, ["runtimeClose", "hookClose"]);
});

test("a failing init hook closes the primary runtime and rejects start with that error", async t => {
    stubPrimary(t, true);
    const failure = new Error("init failed");
    const order: unknown[] = [];
    t.mock.method(Primary.prototype, "start", async function (this: Primary) {
        order.push("runtimeStart");
        return this;
    });
    t.mock.method(Primary.prototype, "close", async function () {
        order.push("runtimeClose");
    });
    const clusterx = new ClusterX(
        options({
            primary: {
                start: () => {
                    order.push("hookStart");
                    throw failure;
                },
                close: () => {
                    order.push("hookClose");
                },
            },
            worker: { start: unselectedHook, close: unselectedHook },
        }),
    );

    await assert.rejects(clusterx.start(), error => error === failure);
    assert.deepEqual(order, ["hookStart", "runtimeClose", "hookClose"]);
    await clusterx.close();
});

test("close during init waits for the hook and never starts the primary runtime", async t => {
    stubPrimary(t, true);
    const order: unknown[] = [];
    let releaseInit!: () => void, enteredInit!: () => void;
    const gate = new Promise<void>(resolve => {
        releaseInit = resolve;
    });
    const entered = new Promise<void>(resolve => {
        enteredInit = resolve;
    });
    t.mock.method(Primary.prototype, "start", async function (this: Primary) {
        order.push("runtimeStart");
        return this;
    });
    t.mock.method(Primary.prototype, "close", async function () {
        order.push("runtimeClose");
    });
    const clusterx = new ClusterX(
        options({
            primary: {
                start: () => {
                    order.push("hookStart");
                    enteredInit();
                    return gate;
                },
                close: () => {
                    order.push("hookClose");
                },
            },
            worker: { start: unselectedHook, close: unselectedHook },
        }),
    );

    const starting = assert.rejects(clusterx.start(), /ClusterX is closed/);
    await entered;
    let settled = false;
    const closing = clusterx.close().then(() => {
        settled = true;
    });
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(settled, false);
    releaseInit();
    await closing;
    await starting;
    assert.deepEqual(order, ["hookStart", "runtimeClose", "hookClose"]);
});

test("a failing primary close hook rejects close", async t => {
    stubPrimary(t, true);
    const failure = new Error("close hook failed");
    t.mock.method(Primary.prototype, "start", async function (this: Primary) {
        return this;
    });
    t.mock.method(Primary.prototype, "close", async function () {});
    const clusterx = new ClusterX(
        options({
            primary: {
                start: () => {},
                close: () => {
                    throw failure;
                },
            },
            worker: { start: unselectedHook, close: unselectedHook },
        }),
    );

    await clusterx.start();
    await assert.rejects(clusterx.close(), error => error === failure);
});

test("forwards an error emitted by the primary runtime", async t => {
    stubPrimary(t, true);
    const failure = new Error("primary runtime failed");
    t.mock.method(Primary.prototype, "start", async function (this: Primary) {
        this.emit("error", failure);
        return this;
    });
    t.mock.method(Primary.prototype, "close", async function () {});
    const clusterx = new ClusterX(options({ primary: { start: () => {} } }));
    const seen: unknown[] = [];
    clusterx.on("error", error => seen.push(error));

    await clusterx.start();
    assert.deepEqual(seen, [failure]);
});

test("worker runs the factory through its runtime without touching primary hooks", async t => {
    stubPrimary(t, false);
    const order: unknown[] = [];
    const handler = () => {};
    const primaryCalls: string[] = [];
    let created: unknown;
    t.mock.method(Worker.prototype, "start", async function (this: Worker, createHandler: () => unknown) {
        order.push("runtimeStart");
        created = await createHandler();
        return this;
    });
    t.mock.method(Worker.prototype, "close", async function () {
        order.push("runtimeClose");
    });
    const clusterx = new ClusterX(
        options({
            primary: {
                start: () => {
                    primaryCalls.push("start");
                },
                onWorker: () => {
                    primaryCalls.push("onWorker");
                },
                close: () => {
                    primaryCalls.push("close");
                },
            },
            worker: {
                start: async () => {
                    order.push("hookStart");
                    return handler;
                },
                close: () => {
                    order.push("hookClose");
                },
            },
        }),
    );

    assert.equal(clusterx.role, "worker");
    assert.equal(await clusterx.start(), clusterx);
    assert.equal(created, handler);
    assert.deepEqual(order, ["runtimeStart", "hookStart"]);
    assert.deepEqual(primaryCalls, []);

    await clusterx.close();
    assert.deepEqual(order, ["runtimeStart", "hookStart", "runtimeClose", "hookClose"]);
});

test("forwards an error emitted by the worker runtime", async t => {
    stubPrimary(t, false);
    const failure = new Error("worker runtime failed");
    t.mock.method(Worker.prototype, "start", async function (this: Worker) {
        this.emit("error", failure);
        return this;
    });
    t.mock.method(Worker.prototype, "close", async function () {});
    const clusterx = new ClusterX(options());
    const seen: unknown[] = [];
    clusterx.on("error", error => seen.push(error));

    await clusterx.start();
    assert.deepEqual(seen, [failure]);
});

test("routes external connections only through a started primary", async t => {
    stubPrimary(t, true);
    const routed: unknown[] = [];
    t.mock.method(Primary.prototype, "start", async function (this: Primary) {
        return this;
    });
    t.mock.method(Primary.prototype, "route", (connection: Socket, head?: Buffer) => routed.push([connection, head]));
    const app = new ClusterX(options({ port: undefined }));
    assert.throws(() => app.route(socket, head), /not started/);
    await app.start();
    app.route(socket, head);
    assert.deepEqual(routed, [["socket", "head"]]);

    stubPrimary(t, false);
    const worker = new ClusterX(options());
    assert.throws(() => worker.route(socket), /routes connections in the primary/);
});
