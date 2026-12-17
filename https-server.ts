import http from "node:http";
import https from "node:https";
import tls from "node:tls";
import type { Socket } from "node:net";

// ClusterX delivers connections with emit("connection"). Bun's https.Server never calls
// SNICallback, lacks setSecureContext() and treats a socket passed that way as plain text, but its
// tls.Server does all three. On Bun a tls.Server therefore terminates TLS in front of an
// http.Server, as roster-server does in lib/https-server.js.
export const isBun = typeof process.versions.bun === "string";
const tlsLayers = new WeakMap<object, tls.Server>();

export type HttpsServer = http.Server & Pick<tls.Server, "setSecureContext">;

/** `https.createServer()` on Node; on Bun, an http.Server behind a tls.Server with the same options. */
export function createHttpsServer(options: tls.TlsOptions, handler?: http.RequestListener): HttpsServer {
    if (!isBun) return https.createServer(options, handler) as unknown as HttpsServer;

    const server = http.createServer(handler) as HttpsServer;
    const tlsServer = tls.createServer({ ALPNProtocols: ["http/1.1"], ...options });
    tlsLayers.set(server, tlsServer);
    tlsServer.on("secureConnection", socket => server.emit("connection", socket));
    tlsServer.on("tlsClientError", (_error, socket) => socket.destroy());
    tlsServer.on("error", error => server.emit("error", error));
    server.setSecureContext = context => tlsServer.setSecureContext(context);
    return server;
}

/** The emitter that receives raw connections for a server: its TLS layer on Bun, itself otherwise. */
export function connectionTarget<T extends object>(server: T): T | tls.Server {
    return tlsLayers.get(server) ?? server;
}

const keepAliveServers = new WeakSet<http.Server>();

// Bun's http.Server does not apply keepAliveTimeout to connections passed to emit("connection").
// An idle keep-alive socket closes once keepAliveTimeout passes after its last response;
// upgraded sockets belong to their handler. Events are observed from emit() because libraries
// such as Socket.IO take over the request and upgrade listeners that exist when they attach.
export function closeIdleKeepAlive(server: http.Server) {
    if (keepAliveServers.has(server)) return;
    keepAliveServers.add(server);
    const idle = new Map<Socket, NodeJS.Timeout>();
    const forget = (socket: Socket) => {
        clearTimeout(idle.get(socket));
        idle.delete(socket);
    };
    const onRequest = (req: http.IncomingMessage, res: http.ServerResponse) => {
        const socket = req.socket;
        forget(socket);
        res.once("finish", () => {
            if (socket.destroyed || server.keepAliveTimeout <= 0) return;
            idle.set(
                socket,
                setTimeout(() => {
                    idle.delete(socket);
                    socket.destroy();
                }, server.keepAliveTimeout).unref(),
            );
        });
    };
    const emit = server.emit;
    server.emit = function (this: http.Server, event: string | symbol, ...args: unknown[]) {
        if (event === "connection") (args[0] as Socket).once("close", () => forget(args[0] as Socket));
        else if (event === "request") onRequest(args[0] as http.IncomingMessage, args[1] as http.ServerResponse);
        else if (event === "upgrade") forget((args[0] as http.IncomingMessage).socket);
        return Reflect.apply(emit, this, [event, ...args]) as boolean;
    } as typeof server.emit;
}
