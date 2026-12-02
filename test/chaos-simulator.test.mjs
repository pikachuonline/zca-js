import assert from "node:assert/strict";
import { once } from "node:events";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import {
    createSessionLifecycle,
    parseRetryAfter,
    SessionScheduler,
    ThreadType,
    ZaloApiError,
} from "../dist/index.js";
import { createZaloSimulator } from "./simulator/zalo-simulator.mjs";

const testOptions = { timeout: 8000 };

test("parseRetryAfter handles numeric seconds, HTTP dates, caps, and invalid headers", () => {
    const now = Date.UTC(2026, 5, 1, 12, 0, 0);
    assert.equal(parseRetryAfter("30", now), 30_000);
    assert.equal(parseRetryAfter("0", now), 0);
    assert.equal(parseRetryAfter("999999", now), 3_600_000);
    assert.equal(parseRetryAfter(new Date(now + 45_000).toUTCString(), now), 45_000);
    assert.equal(parseRetryAfter(new Date(now - 5_000).toUTCString(), now), 0);
    assert.equal(parseRetryAfter("", now), null);
    assert.equal(parseRetryAfter("invalid-date", now), null);
    assert.equal(parseRetryAfter(undefined, now), null);
});

test("SessionScheduler enforces concurrency, priority ordering, AIMD slowdown/recovery, and abort", testOptions, async () => {
    const scheduler = new SessionScheduler({
        maxConcurrency: 1,
        minGapMs: 10,
        maxDelayMultiplier: 4,
        defaultCooldownMs: 1000,
        failFastOnCooldown: true,
        random: () => 0.5,
    });

    let active = 0;
    let peakActive = 0;
    const order = [];
    let releaseFirst;
    const firstGate = new Promise((r) => {
        releaseFirst = r;
    });

    const p1 = scheduler.schedule(async () => {
        active++;
        peakActive = Math.max(peakActive, active);
        order.push("first");
        await firstGate;
        active--;
        return 1;
    });

    const controller = new AbortController();
    const pLow = scheduler.schedule(async () => {
        order.push("low");
        return "low";
    }, { priority: "low" });
    const pNormal = scheduler.schedule(async () => {
        order.push("normal");
        return "normal";
    }, { priority: "normal" });
    const pAborted = scheduler.schedule(async () => {
        order.push("aborted");
        return "aborted";
    }, { priority: "normal", signal: controller.signal });
    const pHigh = scheduler.schedule(async () => {
        order.push("high");
        return "high";
    }, { priority: "high" });

    controller.abort(new Error("cancelled while queued"));
    await assert.rejects(pAborted, /cancelled while queued/);

    releaseFirst();
    assert.deepEqual(await Promise.all([p1, pHigh, pNormal, pLow]), [1, "high", "normal", "low"]);
    assert.equal(peakActive, 1);
    assert.deepEqual(order, ["first", "high", "normal", "low"]);

    // AIMD multiplicative slowdown and linear recovery
    scheduler.onTransientFailure();
    assert.equal(scheduler.getStats().delayMultiplier, 1.25);
    scheduler.onRateLimited("1");
    assert.equal(scheduler.getStats().delayMultiplier, 2.5);
    assert.equal(scheduler.isInCooldown(), true);

    await assert.rejects(
        scheduler.schedule(async () => "should-not-run", { priority: "high" }),
        (err) => err instanceof ZaloApiError && err.status === 429,
    );

    scheduler.onSuccess();
    assert.equal(scheduler.getStats().delayMultiplier, 2.45);
    scheduler.clear();
});

test("requestWithFailover retries next shard for read-only calls while sendMessage dispatches once", testOptions, async (t) => {
    const sim = await createZaloSimulator({ wsNodes: 1 });
    t.after(() => sim.close());

    const scheduler = new SessionScheduler({ maxConcurrency: 2, minGapMs: 0 });
    t.after(() => scheduler.clear());
    const { api } = sim.createApi({ options: { scheduler } });

    // getUserInfo fails over shard 1 (503) -> shard 2 (200)
    sim.injectHttpFailure("profile1.sim.zalo", { status: 503 });
    const userInfo = await api.getUserInfo("200001");
    assert.equal(userInfo.changed_profiles["200001_0"].userId, "200001");
    assert.equal(
        sim.httpRequests.filter((r) => r.pathname.includes("/getprofiles/v2")).length,
        2,
    );

    // findUser fails over shard 1 (transport error) -> shard 2 (200)
    sim.injectHttpFailure("friend1.sim.zalo", new TypeError("socket reset"));
    const found = await api.findUser("0909123456");
    assert.equal(found.uid, "999001");
    assert.equal(
        sim.httpRequests.filter((r) => r.pathname.includes("/api/friend/profile/get")).length,
        2,
    );

    // keepAlive fails over shard 1 (502) -> shard 2 (200)
    sim.injectHttpFailure("chat1.sim.zalo/api/chat/keepalive", { status: 502 });
    const alive = await api.keepAlive();
    assert.equal(alive.config_vesion, 1);

    // sendMessage MUST NEVER failover — strict single-dispatch invariant
    sim.injectHttpFailure("chat1.sim.zalo/api/message", { status: 503 });
    const sendReqsBefore = sim.httpRequests.filter((r) => r.pathname.includes("/api/message")).length;
    await assert.rejects(
        api.sendMessage({ msg: "Don't duplicate" }, "200001", ThreadType.User, { receiptMode: "exact" }),
        (err) => err instanceof ZaloApiError && err.phase === "http" && err.status === 503,
    );
    const sendReqsAfter = sim.httpRequests.filter((r) => r.pathname.includes("/api/message")).length;
    assert.equal(sendReqsAfter - sendReqsBefore, 1);
});

test("SessionLifecycle orchestrates keepAlive, auto-delivered batching, markThreadSeen cancellation, idle/active presence, and 429 cooldown skip", testOptions, async (t) => {
    const sim = await createZaloSimulator({ wsNodes: 1 });
    t.after(() => sim.close());

    let clock = 1_000_000;
    const scheduler = new SessionScheduler({ maxConcurrency: 1, minGapMs: 0, failFastOnCooldown: true, now: () => clock });
    t.after(() => scheduler.clear());
    const { api, listener } = sim.createApi({ options: { scheduler } });

    const lifecycle = createSessionLifecycle(api, {
        keepAlive: true,
        keepAliveIntervalMs: 45,
        presence: true,
        idleTimeoutMs: 90,
        autoDelivered: true,
        deliveredDelayMs: [35, 35],
        now: () => clock,
        random: () => 0.5,
    });

    const events = {
        keepalive: 0,
        delivered: [],
        seen: [],
        presence: [],
        errors: [],
    };
    lifecycle.on("keepalive", () => events.keepalive++);
    lifecycle.on("delivered", (threadId, count) => events.delivered.push({ threadId, count }));
    lifecycle.on("seen", (threadId, count) => events.seen.push({ threadId, count }));
    lifecycle.on("presence", (state) => events.presence.push(state));
    lifecycle.on("error", (err) => events.errors.push(err));

    lifecycle.start();
    t.after(() => lifecycle.stop());

    const ready = once(listener, "ready");
    listener.start({ retryOnClose: false });
    t.after(() => listener.stop());
    await ready;

    // 1. Incoming burst in thread 200001 batches into a single deliveredv2 call
    await sim.pushMessage({ msgId: "8001", cliMsgId: "80010", uidFrom: "200001", content: "Mot", st: 2, at: 5, cmd: 501, ts: "1700001" });
    await sim.pushMessage({ msgId: "8002", cliMsgId: "80020", uidFrom: "200001", content: "Hai", st: 3, at: 6, cmd: 501, ts: "1700002" });
    await delay(90);

    assert.equal(events.delivered.length, 1);
    assert.deepEqual(events.delivered[0], { threadId: "200001", count: 2 });
    const deliveredReqs = sim.httpRequests.filter((r) => r.pathname.includes("/deliveredv2"));
    assert.equal(deliveredReqs.length, 1);
    assert.equal(JSON.parse(deliveredReqs[0].params.msgInfos).data.length, 2);

    // 2. markThreadSeen sends seenv2 for those messages and returns false if called again immediately
    assert.equal(await lifecycle.markThreadSeen("200001"), true);
    assert.equal(await lifecycle.markThreadSeen("200001"), false);
    assert.deepEqual(events.seen, [{ threadId: "200001", count: 2 }]);

    // 3. New incoming message + immediate markThreadSeen cancels pending delivered timer (no redundant deliveredv2)
    await sim.pushMessage({ msgId: "8003", cliMsgId: "80030", uidFrom: "200002", content: "Ba" });
    await delay(10);
    assert.equal(await lifecycle.markThreadSeen("200002"), true);
    await delay(60);
    assert.equal(
        sim.httpRequests.filter((r) => r.pathname.includes("/deliveredv2")).length,
        1,
    );
    assert.equal(
        sim.httpRequests.filter((r) => r.pathname.includes("/seenv2")).length,
        2,
    );

    // 4. Periodic keepAlive runs while connected, then suppresses during 429 cooldown
    await delay(60);
    assert.ok(events.keepalive >= 1);

    const keepAliveCountBeforeCooldown = events.keepalive;
    scheduler.onRateLimited("1");
    await delay(70);
    assert.equal(events.keepalive, keepAliveCountBeforeCooldown);

    // 5. Idle timeout transitions active -> idle, and markActivity restores idle -> active
    clock += 1100;
    await delay(50);
    assert.equal(lifecycle.getPresenceState(), "idle");
    assert.ok(events.presence.includes("idle"));

    await lifecycle.markActivity();
    assert.equal(lifecycle.getPresenceState(), "active");
    assert.ok(events.presence.includes("active"));

    const statusCalls = sim.httpRequests
        .filter((r) => r.pathname.includes("/api/social/profile/ping") || r.pathname.includes("/api/social/profile/deactive"))
        .map((r) => ({ pathname: r.pathname, status: r.params?.status }));
    assert.deepEqual(statusCalls, [
        { pathname: "/api/social/profile/deactive", status: 0 },
        { pathname: "/api/social/profile/ping", status: 1 },
    ]);
    assert.deepEqual(events.errors, []);

    lifecycle.stop();
});
