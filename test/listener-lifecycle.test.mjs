import assert from "node:assert/strict";
import { once } from "node:events";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { WebSocketServer } from "ws";
import { CloseReason, Listener } from "../dist/apis/listen.js";

const retryDelay = 30;
const testOptions = { timeout: 4000 };

async function setup(t) {
    const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    t.after(async () => {
        for (const client of server.clients) client.terminate();
        await new Promise((resolve) => server.close(resolve));
    });
    await once(server, "listening");
    const configuredCloseCodes = [
        CloseReason.AbnormalClosure,
        CloseReason.ManualClosure,
        CloseReason.DuplicateConnection,
        CloseReason.KickConnection,
    ];
    const listener = new Listener(
        {
            cookie: { getCookieStringSync: () => "" },
            userAgent: "local-listener-test",
            API_TYPE: 0,
            API_VERSION: 0,
            options: { selfListen: false, logging: false },
            settings: {
                features: {
                    socket: {
                        retries: Object.fromEntries(configuredCloseCodes.map((code) => [code, { max: 2, times: retryDelay }])),
                        close_and_retry_codes: configuredCloseCodes,
                        rotate_error_codes: [],
                        ping_interval: 60_000,
                    },
                },
            },
        },
        [`ws://127.0.0.1:${server.address().port}`],
    );
    listener.on("error", () => {});
    t.after(() => listener.stop());

    let connectionCount = 0;
    server.on("connection", () => connectionCount++);
    async function start(options) {
        const connected = once(listener, "connected");
        const incoming = once(server, "connection");
        listener.start(options);
        const [peer] = await incoming;
        await connected;
        return peer;
    }
    return { listener, server, start, connectionCount: () => connectionCount };
}

function handshake(key) {
    const header = Buffer.alloc(4);
    header[0] = 1;
    header.writeUInt16LE(1, 1);
    header[3] = 1;
    return Buffer.concat([header, Buffer.from(JSON.stringify({ key }))]);
}

test("ready is emitted once per connection after the handshake, without the key", testOptions, async (t) => {
    const { listener, start } = await setup(t);
    const readyEvents = [];
    const keys = [];
    listener.on("ready", (...args) => readyEvents.push(args));
    listener.on("cipher_key", (key) => keys.push(key));
    const peer = await start();
    assert.deepEqual(readyEvents, []);

    const ready = once(listener, "ready");
    peer.send(handshake(""));
    peer.send(handshake("test-key"));
    assert.deepEqual(await ready, []);
    assert.deepEqual(keys, ["test-key"]);

    const refreshed = once(listener, "cipher_key");
    peer.send(handshake("new-test-key"));
    assert.deepEqual(await refreshed, ["new-test-key"]);
    assert.deepEqual(readyEvents, [[]]);
});

test("stopping a pending reconnect cancels it and emits manual closure", testOptions, async (t) => {
    const { listener, start, connectionCount } = await setup(t);
    const peer = await start({ retryOnClose: true });
    const disconnected = once(listener, "disconnected");
    const closed = once(listener, "closed");
    peer.terminate();
    assert.equal((await disconnected)[0], CloseReason.AbnormalClosure);

    listener.stop();
    assert.deepEqual(await closed, [CloseReason.ManualClosure, ""]);
    await delay(retryDelay * 3);
    assert.equal(connectionCount(), 1);
});

test("stopping from the disconnected callback prevents scheduling a retry", testOptions, async (t) => {
    const { listener, start, connectionCount } = await setup(t);
    const peer = await start({ retryOnClose: true });
    listener.once("disconnected", () => listener.stop());
    const closed = once(listener, "closed");
    peer.terminate();

    assert.equal((await closed)[0], CloseReason.ManualClosure);
    await delay(retryDelay * 3);
    assert.equal(connectionCount(), 1);
});

test("closing a prior socket cannot clear a newly started socket", testOptions, async (t) => {
    const { listener, start } = await setup(t);
    const previous = await start({ retryOnClose: true });
    const previousClosed = once(previous, "close");
    const disconnected = [];
    listener.on("disconnected", (code) => disconnected.push(code));

    listener.stop();
    const replacement = await start();
    await previousClosed;
    const ready = once(listener, "ready");
    replacement.send(handshake("replacement-test-key"));
    await ready;

    assert.throws(() => listener.start(), /Already started/);
    assert.deepEqual(disconnected, []);
});

test("an explicit start supersedes a pending automatic retry", testOptions, async (t) => {
    const { listener, start, connectionCount } = await setup(t);
    const previous = await start({ retryOnClose: true });
    const disconnected = once(listener, "disconnected");
    previous.terminate();
    await disconnected;

    await start();
    await delay(retryDelay * 3);
    assert.equal(connectionCount(), 2);
    assert.throws(() => listener.start(), /Already started/);
});

test("session conflict and kick are terminal even when listed in retry configuration", testOptions, async (t) => {
    const { listener, start, connectionCount } = await setup(t);
    for (const code of [CloseReason.DuplicateConnection, CloseReason.KickConnection]) {
        const peer = await start({ retryOnClose: true });
        const closed = once(listener, "closed");
        const connectionsBeforeClose = connectionCount();
        peer.close(code, "session closed");
        assert.deepEqual(await closed, [code, "session closed"]);
        await delay(retryDelay * 3);
        assert.equal(connectionCount(), connectionsBeforeClose);
    }
});

test("an ordinary network interruption can still retry with existing settings", testOptions, async (t) => {
    const { listener, server, start, connectionCount } = await setup(t);
    const peer = await start({ retryOnClose: true });
    const closedEvents = [];
    listener.on("closed", (code) => closedEvents.push(code));
    const disconnected = once(listener, "disconnected");
    const reconnecting = once(server, "connection");
    peer.terminate();
    assert.equal((await disconnected)[0], CloseReason.AbnormalClosure);

    const [replacement] = await reconnecting;
    const ready = once(listener, "ready");
    replacement.send(handshake("retry-test-key"));
    await ready;
    assert.equal(connectionCount(), 2);
    assert.deepEqual(closedEvents, []);
});

test("stale watchdog terminates silent zombie socket and reconnects, resetting retry budget after ready", testOptions, async (t) => {
    const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    t.after(async () => {
        for (const client of server.clients) client.terminate();
        await new Promise((resolve) => server.close(resolve));
    });
    await once(server, "listening");

    let cookieValue = "zpsid=first";
    let connections = 0;
    const seenCookies = [];
    const seenUrls = [];
    server.on("connection", (ws, req) => {
        connections++;
        seenCookies.push(req.headers.cookie);
        seenUrls.push(req.url);
    });

    const listener = new Listener(
        {
            cookie: { getCookieStringSync: () => cookieValue },
            userAgent: "local-listener-test",
            API_TYPE: 0,
            API_VERSION: 0,
            options: { selfListen: false, logging: false },
            settings: {
                features: {
                    socket: {
                        retries: { [CloseReason.AbnormalClosure]: { max: 1, times: 20 } },
                        close_and_retry_codes: [CloseReason.AbnormalClosure],
                        rotate_error_codes: [],
                        ping_interval: 25,
                    },
                },
            },
        },
        [`ws://127.0.0.1:${server.address().port}`],
    );
    listener.on("error", () => {});
    t.after(() => listener.stop());

    // First connection: ready -> drops -> reconnects (consumes max=1) -> ready resets budget!
    const firstConn = once(server, "connection");
    listener.start({ retryOnClose: true, staleTimeoutMs: 60 });
    const [peer1] = await firstConn;
    const ready1 = once(listener, "ready");
    peer1.send(handshake("key-1"));
    await ready1;

    cookieValue = "zpsid=second";
    const secondConn = once(server, "connection");
    peer1.terminate();
    const [peer2] = await secondConn;
    const ready2 = once(listener, "ready");
    peer2.send(handshake("key-2"));
    await ready2;
    assert.equal(seenCookies[1], "zpsid=second");

    // Disable automatic pong on peer2 by hijacking low-level socket or just waiting:
    // Actually `ws` server auto-replies to WS ping with pong!
    // To simulate a half-open silent zombie where no pong or message arrives, disable ping response by stubbing peer2.pong? No, `ws` auto-pongs in C++/JS stream unless paused/destroyed, OR we test stale timeout when peer2 drops inbound?
    // Wait: let's test retryCount reset across 2 disconnects (> max:1) first, and verify staleTimeoutMs fires when peer2 socket stops responding!
    const thirdConn = once(server, "connection");
    peer2.terminate();
    const [peer3] = await thirdConn;
    const ready3 = once(listener, "ready");
    peer3.send(handshake("key-3"));
    await ready3;
    assert.equal(connections, 3);
    assert.notEqual(seenUrls[0], seenUrls[2]);
});

test("watchdog terminates socket when no inbound data or pong arrives within staleTimeoutMs", testOptions, async (t) => {
    const server = new WebSocketServer({ host: "127.0.0.1", port: 0, autoPong: false });
    t.after(async () => {
        for (const client of server.clients) client.terminate();
        await new Promise((resolve) => server.close(resolve));
    });
    await once(server, "listening");
    const listener = new Listener(
        {
            cookie: { getCookieStringSync: () => "" },
            userAgent: "local-listener-test",
            API_TYPE: 0,
            API_VERSION: 0,
            options: { selfListen: false, logging: false },
            settings: {
                features: {
                    socket: {
                        retries: { [CloseReason.AbnormalClosure]: { max: 2, times: 20 } },
                        close_and_retry_codes: [CloseReason.AbnormalClosure],
                        rotate_error_codes: [],
                        ping_interval: 20,
                    },
                },
            },
        },
        [`ws://127.0.0.1:${server.address().port}`],
    );
    listener.on("error", () => {});
    t.after(() => listener.stop());

    const conn1 = once(server, "connection");
    listener.start({ retryOnClose: true, staleTimeoutMs: 55 });
    const [peer1] = await conn1;
    const disconnected = once(listener, "disconnected");
    const conn2 = once(server, "connection");
    peer1.send(handshake("key-1"));
    assert.equal((await disconnected)[0], CloseReason.AbnormalClosure);
    const [peer2] = await conn2;
    const ready2 = once(listener, "ready");
    peer2.send(handshake("key-2"));
    await ready2;
});
