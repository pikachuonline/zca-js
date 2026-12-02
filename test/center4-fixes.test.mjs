import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { once } from "node:events";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { WebSocketServer } from "ws";
import { Listener } from "../dist/apis/listen.js";
import { SessionScheduler } from "../dist/session/scheduler.js";

test("scheduler runs queued work in the caller's async context, not the previous task's", async () => {
    const als = new AsyncLocalStorage();
    const scheduler = new SessionScheduler({ maxConcurrency: 1 });
    const seen = [];
    const job = (label) => scheduler.schedule(async () => {
        seen.push([label, als.getStore() ?? null]);
        await delay(5);
    });
    await Promise.all([als.run("first-deadline", () => job("first")), job("second"), als.run("third-deadline", () => job("third"))]);
    assert.deepEqual(seen, [["first", "first-deadline"], ["second", null], ["third", "third-deadline"]]);
});

test("a throwing error callback does not stall later WebSocket frames", { timeout: 4000 }, async (t) => {
    const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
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
            settings: { features: { socket: { retries: {}, close_and_retry_codes: [], rotate_error_codes: [], ping_interval: 60_000 } } },
        },
        [`ws://127.0.0.1:${server.address().port}`],
    );
    listener.on("error", () => {});
    listener.onError(() => {
        throw new Error("error callback failed");
    });
    t.after(() => listener.stop());
    const incoming = once(server, "connection");
    listener.start();
    const [peer] = await incoming;
    const header = Buffer.from([1, 1, 0, 1]);
    const ready = once(listener, "ready");
    peer.send(Buffer.concat([header, Buffer.from("{not json")]));
    peer.send(Buffer.concat([header, Buffer.from(JSON.stringify({ key: "k1" }))]));
    await ready;
});
