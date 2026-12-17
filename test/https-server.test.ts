import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import http from "node:http";
import net from "node:net";
import test from "node:test";
import type { TestContext } from "node:test";
import tls from "node:tls";
import { createHttpsServer, serverHandler } from "../index.ts";

function fixture(host: string) {
    const pem = execFileSync(
        "openssl",
        ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "-", "-subj", `/CN=${host}.example.com`],
        { stdio: ["ignore", "pipe", "ignore"] },
    );
    return { key: pem, cert: pem };
}

const primary = fixture("primary");

// Raw connections reach the server through serverHandler, as in a ClusterX worker.
async function serve(t: TestContext, server: http.Server) {
    const accept = serverHandler(server);
    const front = net.createServer(connection => accept(connection));
    await new Promise<void>(resolve => front.listen(0, "127.0.0.1", resolve));
    t.after(() => front.close());
    return (front.address() as net.AddressInfo).port;
}

// Like Socket.IO's attach, take over the request listeners that exist once the server is adapted.
function takeOverRequests(server: http.Server) {
    const listeners = server.listeners("request") as http.RequestListener[];
    server.removeAllListeners("request");
    server.on("request", (req, res) => {
        for (const listener of listeners) listener.call(server, req, res);
    });
}

function connect(port: number, secure: boolean) {
    const socket = secure
        ? tls.connect({ port, servername: "primary.example.com", rejectUnauthorized: false })
        : net.connect(port, "127.0.0.1");
    return new Promise<net.Socket>((resolve, reject) =>
        socket.once(secure ? "secureConnect" : "connect", () => resolve(socket)).once("error", reject),
    );
}

async function exchange(port: number, secure: boolean, headers: string) {
    const socket = await connect(port, secure);
    socket.write(`GET / HTTP/1.1\r\nHost: primary.example.com\r\n${headers}\r\n`);
    const status = await new Promise<string>(resolve =>
        socket.once("data", data => resolve(String(data).split("\r\n")[0])),
    );
    socket.resume();
    const answered = Date.now();
    const closed = new Promise<number>(resolve => socket.once("close", () => resolve(Date.now() - answered)));
    return { socket, status, closed };
}

test("an HTTPS server serves handed-over connections and new ones get a renewed certificate", async t => {
    const server = createHttpsServer(primary, (req, res) => res.end());
    const port = await serve(t, server);
    const presented = async () => {
        const socket = (await connect(port, true)) as tls.TLSSocket;
        const name = socket.getPeerCertificate().subject.CN;
        socket.destroy();
        return name;
    };
    assert.equal(await presented(), "primary.example.com");
    server.setSecureContext(fixture("alias"));
    assert.equal(await presented(), "alias.example.com");
});

test("an HTTPS server destroys a connection that stalls its handshake", async t => {
    const port = await serve(t, createHttpsServer({ ...primary, handshakeTimeout: 100 }));
    const stalled = net.connect(port, "127.0.0.1");
    stalled.on("error", () => {});
    stalled.resume();
    await new Promise(resolve => stalled.once("close", resolve));
});

for (const secure of [false, true]) {
    const create = () =>
        secure ? createHttpsServer(primary, (req, res) => res.end()) : http.createServer((req, res) => res.end());
    const kind = secure ? "HTTPS" : "HTTP";

    test(`an idle keep-alive ${kind} connection closes after keepAliveTimeout`, async t => {
        const server = create();
        server.keepAliveTimeout = 100;
        const port = await serve(t, server);
        takeOverRequests(server);
        const { status, closed } = await exchange(port, secure, "");
        assert.equal(status, "HTTP/1.1 200 OK");
        // Node closes one second after keepAliveTimeout; Bun alone would never close it.
        assert.ok((await closed) < 3000);
    });

    test(`an upgraded ${kind} connection stays open past keepAliveTimeout`, async t => {
        const server = create();
        server.keepAliveTimeout = 100;
        server.on("upgrade", (req, socket) =>
            socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"),
        );
        const port = await serve(t, server);
        const { socket, status } = await exchange(port, secure, "Upgrade: websocket\r\nConnection: Upgrade\r\n");
        assert.equal(status, "HTTP/1.1 101 Switching Protocols");
        await new Promise(resolve => setTimeout(resolve, 300));
        assert.equal(socket.destroyed, false);
        socket.destroy();
    });
}
