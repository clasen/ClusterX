import assert from "node:assert/strict";
import http from "node:http";
import { EventEmitter, once } from "node:events";
import type { Socket } from "node:net";
import { Duplex } from "node:stream";
import test from "node:test";
import { serverHandler } from "../index.ts";
import type { ConnectionServer } from "../index.ts";

// An in-memory duplex stands in for the TCP socket the HTTP server parses.
function memorySocket() {
    const chunks: Buffer[] = [];
    const socket = new Duplex({
        read() {},
        write(chunk, encoding, callback) {
            chunks.push(Buffer.from(chunk));
            callback();
        },
        final(callback) {
            this.push(null);
            callback();
        },
    });
    return { socket: socket as Socket, response: () => Buffer.concat(chunks).toString() };
}

test("adapts a server without listening, closing it, or resuming the connection", () => {
    const server = Object.assign(new EventEmitter(), {
        listen: () => assert.fail("the adapter must not listen"),
        close: () => assert.fail("the adapter must not close the server"),
    });
    const connection = { resume: () => assert.fail("ClusterX resumes after the handler returns") } as unknown as Socket;
    const accepted: unknown[] = [];
    server.on("connection", socket => accepted.push(socket));
    serverHandler(server)(connection);
    assert.deepEqual(accepted, [connection]);
});

test("an unbound Node HTTP server serves requests through the adapter", async t => {
    const server = http.createServer((req, res) => res.end(`${req.headers.host}${req.url}`));
    t.mock.method(server, "listen", () => assert.fail("no listening port is needed"));
    const { socket, response } = memorySocket();
    t.after(() => socket.destroy());
    const closed = once(socket, "close");
    serverHandler(server)(socket);
    socket.push("GET /hello HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n");
    socket.resume();
    await closed;
    assert.match(response(), /^HTTP\/1\.1 200 OK/);
    assert.match(response(), /example\.test\/hello$/);
    assert.equal(server.listening, false);
});

test("preserves upgrade handlers attached by an external server owner", async t => {
    const server = http.createServer();
    const upgrades: { url: string | undefined; head: string }[] = [];
    server.on("upgrade", (req, socket, head) => {
        upgrades.push({ url: req.url, head: head.toString() });
        socket.end("upgraded");
    });
    const { socket, response } = memorySocket();
    t.after(() => socket.destroy());
    const finished = once(socket, "finish");
    serverHandler(server)(socket);
    socket.push(
        "GET /socket HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\npayload",
    );
    socket.resume();
    await finished;
    assert.deepEqual(upgrades, [{ url: "/socket", head: "payload" }]);
    assert.equal(response(), "upgraded");
});

test("rejects invalid or unconfigured servers", () => {
    assert.throws(() => serverHandler({} as ConnectionServer), /requires a server with emit/);
    assert.throws(() => serverHandler(new EventEmitter())({} as Socket), /no connection handler/);
});
