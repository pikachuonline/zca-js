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
