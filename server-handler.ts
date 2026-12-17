import http from "node:http";
import type { Socket } from "node:net";
import { closeIdleKeepAlive, connectionTarget, isBun } from "./https-server.ts";
import type { ConnectionHandler } from "./worker.ts";

/** The part of a Node server ClusterX uses: delivering an accepted connection. */
export interface ConnectionServer {
    emit(event: "connection", connection: Socket): boolean;
}

/**
 * Adapts a Node server without owning its listener, TLS configuration, or lifecycle. A server from
 * createHttpsServer() receives connections through its TLS layer; on Bun, an http.Server also gets
 * the keepAliveTimeout Bun skips for connections passed to emit("connection").
 */
export default function serverHandler(server: ConnectionServer): ConnectionHandler {
    if (!server || typeof server.emit !== "function") {
        throw new TypeError("ClusterX serverHandler requires a server with emit()");
    }
    if (isBun && server instanceof http.Server) closeIdleKeepAlive(server);
    const target = connectionTarget(server);
    return connection => {
        if (!target.emit("connection", connection)) {
            throw new Error("ClusterX server has no connection handler");
        }
    };
}
