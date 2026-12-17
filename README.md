# ClusterX

ClusterX distributes TCP connections across Node.js or Bun processes with IP-based affinity. The primary process accepts paused sockets and hands them over IPC to the selected worker when it is ready. Each worker initializes its application before receiving traffic.

The API brings primary and worker startup into a single entry point. It suits applications that need connection affinity, asynchronous setup, and control over each process's initialization and cleanup. Your application supplies the connection handler; ClusterX manages the TCP listener, socket transfers, and worker replacement.

## HTTP usage

Install with `npm install clusterx`. Save the following example as `server.mjs` and run `node server.mjs`.

```js
import http from "node:http"
import ClusterX, { serverHandler } from "clusterx"

const app = new ClusterX({
    port: 3000,
    workers: 2,
    maxPendingConnections: 256,
    pendingConnectionTimeoutMs: 5000,
    shutdownTimeoutMs: 10000,
    worker: {
        async start() {
            const server = http.createServer((request, response) => {
                response.end(`Worker ${process.pid}\n`)
            })
            return serverHandler(server)
        },
    },
})

async function stop(code) {
    if (code !== 0) process.exitCode = code
    try {
        await app.close()
    } catch (error) {
        console.error(error)
        process.exitCode = 1
    }
    process.exit(process.exitCode ?? code)
}

process.on("SIGINT", () => { void stop(0) })
process.on("SIGTERM", () => { void stop(0) })
app.on("error", error => {
    console.error(error)
    void stop(1)
})

try {
    await app.start()
} catch (error) {
    console.error(error)
    await stop(1)
}
```

The worker's HTTP server does not call `listen()`: it receives connections from the primary through `serverHandler(server)`. The adapter emits the server's `connection` event. It does not configure TLS, open ports, or close the server.

You can also adapt a server with `upgrade` handlers, or an HTTPS server built with `createHttpsServer(options, handler)`. It takes `tls.createServer()` options, so certificates, `SNICallback`, and `handshakeTimeout` stay with your application, and the server keeps `setSecureContext()` for renewals. Your application owns server creation and integration with libraries such as Socket.IO.

On Bun, `https.Server` does not terminate TLS on connections passed to `emit("connection")`, so `createHttpsServer()` puts a `tls.Server` in front of an `http.Server` and `serverHandler()` delivers connections to it. Bun's `http.Server` also skips `keepAliveTimeout` for those connections; `serverHandler()` closes an idle keep-alive connection once `keepAliveTimeout` passes after its last response. On Node.js, `createHttpsServer()` returns `https.createServer()`. Bun 1.4.3 or later is required for `setSecureContext()`.

## Configuration

`new ClusterX(options)` selects the role using `cluster.isPrimary`. Required options must be supplied in both roles.

| Option | Contract |
| --- | --- |
| `port` | Integer from `0` to `65535`. `0` asks the operating system for an available port. Omit it when another process accepts the connections; see [External listeners](#external-listeners). |
| `workers` | Positive safe integer. Fixed number of workers. |
| `maxPendingConnections` | Positive integer. Total pending connection limit in the primary, shared across worker queues. |
| `pendingConnectionTimeoutMs` | Positive integer. Maximum time a connection can wait in a queue. |
| `shutdownTimeoutMs` | Positive safe integer. Worker exit deadline in the primary and accepted socket drain deadline in each worker. |
| `worker.start` | Required function that returns a connection handler, directly or through a promise. |
| `logger` | Optional; defaults to `console`. Must provide `warn` and `error` methods. |
| `selectWorker(connection, count)` | Optional synchronous function. Returns a worker index from `0` to `count - 1`. Defaults to hashing `connection.remoteAddress`. |
| `primary` | Optional object with `start`, `onWorker`, and `close` hooks. |
| `worker.close` | Optional hook for releasing application resources in the worker. |

Limits and timeouts have no defaults.

## Startup and hooks

In the primary process, `start()` awaits `primary.start()`, opens the TCP listener, and forks the workers. It calls `primary.onWorker(child, index)` synchronously for every new process, including replacements. Use this hook to register listeners or coordinators on the `cluster.Worker`; its return value is not awaited.

In each worker, ClusterX installs the IPC listener first, then awaits `worker.start()`. Once it has a connection handler, it announces that it can receive sockets. The entry module also runs in child processes, so role-specific initialization belongs inside the corresponding hooks.

`await app.start()` returns the instance. In the primary, it means the listener is open and workers have been forked; it does not wait for every worker's application to be ready. In a worker, it means its handler is ready. `app.role` returns `"primary"` or `"worker"`.

An instance can only start once. If startup fails, ClusterX attempts to close its resources and run the close hook for the role whose initialization began. If cleanup also fails, `start()` rejects with an `AggregateError` containing both errors.

### Custom handlers

`worker.start()` can return a `(connection) => void | Promise<void>` function to work directly with a `net.Socket`. The handler installs listeners or prepares the protocol. ClusterX resumes the socket after the handler completes, including when it returns a promise.

Since the socket remains paused during setup, the handler must not wait for incoming data before resolving its promise. If it throws or rejects, ClusterX destroys the connection and emits `error` on the instance.

## Affinity and pending connections

The default selector computes `hash(remoteAddress) % workers`. With the same worker count, an IP maps to the same index. When a process exits, ClusterX forks a replacement at that index and preserves connections still in the queue, subject to their original timeouts. It does not recover sockets already handed off or the previous process's in-memory state.

Each worker receives one socket transfer at a time. Its IPC acknowledgment allows the next transfer; it does not wait for a request or an asynchronous handler to finish. This regulates connection transfers without limiting how many requests the application processes concurrently.

When the selected worker is not ready for another transfer, the connection waits in its queue. If the global limit is reached or the timeout expires, ClusterX destroys the socket. A failed IPC transfer also destroys that connection without retrying delivery. These rejections happen at the TCP layer and do not produce an HTTP response.

Affinity uses the TCP peer's IP address. Clients behind the same proxy or NAT may land on the same worker, and `X-Forwarded-For` does not affect selection. The selector runs before reading HTTP data, so it must decide using information available on the socket. Changing the worker count can change an IP's assignment.

ClusterX does not share sessions, rooms, or other application state across processes. Applications that need shared state must provide their own coordination.

## External listeners

Without `port`, the primary opens no listener and only forks the workers. The application passes each connection it accepted with `app.route(connection, head)`. `head` is an optional `Buffer` with bytes already read from the connection, such as the TLS ClientHello a router used to pick the site. The worker puts it back with `unshift()` before calling the handler, and then does not resume the connection: a TLS wrapper created by the handler owns the stream, and resuming it would pass the head by the wrapper. Without `head`, the worker resumes as usual.

`route()` is only available in a started primary. The connection keeps its peer address, so the default selector still applies affinity by client IP. The connection must not carry unread data beyond `head` when it is routed, because the bytes another process buffered do not travel with the handle. A TLS client waits for the server after its ClientHello, which makes this safe for TLS; plain connections must arrive paused.

Each worker runs the module that `cluster.fork()` executes. When the primary runs inside a process started by another entry point, call `cluster.setupPrimary({ exec })` before `start()`.

## Shutdown and errors

`app.close()` returns a promise and is idempotent: subsequent calls receive the same promise. It stops the transport before running the active role's `close` hook.

- In the primary, it stops accepting connections, destroys pending ones, and sends `SIGTERM` to workers. It waits for their exit and sends `SIGKILL` to those that exceed `shutdownTimeoutMs`. Workers are not replaced during shutdown.
- In a worker, it removes the IPC listener and waits for accepted sockets to close. When `shutdownTimeoutMs` expires, it destroys the remaining sockets. It then runs `worker.close()`.

Your application must handle signals, call `close()` in each process, and decide when to exit. It must also close its database clients, timers, servers, and other resources. The transport deadline does not impose a timeout on hooks: initialization or a close hook that never finishes can leave `close()` pending. During cluster shutdown, the primary's deadline may force a worker to exit before its cleanup completes.

Register an `error` listener before starting. ClusterX extends `EventEmitter` and forwards errors from the TCP listener, worker selection, and connection handlers. IPC delivery failures and queue rejections are reported through `logger`. Handle startup and shutdown failures through their promises as well.

## Transport without process management

The module exports `StickyCluster` for applications that already manage their listener, worker creation, and process lifecycle:

```js
import { StickyCluster } from "clusterx"
```

Construct it with `maxPendingConnections`, `pendingConnectionTimeoutMs`, and an optional `logger`. In the primary, `registerWorker(index, child)` registers each process and `route(index, connection)` transfers or queues a socket. In the worker, `listen(process)` installs the IPC listener and `ready(handler)` announces readiness.

With this API, your application must pause sockets before handing them off, resume them at the destination, and handle errors from its connection handler. `close()` is synchronous: it removes listeners and destroys queued connections without closing sockets already delivered or terminating processes.

## Tests

From the package directory, use Node.js 22.18 or later to run the TypeScript tests. The HTTPS tests use the OpenSSL command-line tool to generate temporary certificates in memory.

```sh
pnpm test
pnpm test:bun
```

The suite covers affinity, IPC delivery, queue limits, worker replacement, hooks, errors, and shutdown. Orchestration tests simulate processes and IPC; HTTP adapter tests use in-memory streams. They do not establish deployment behavior with real processes and traffic.
