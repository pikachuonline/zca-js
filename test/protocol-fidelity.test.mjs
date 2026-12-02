import assert from "node:assert/strict";
import { once } from "node:events";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { buildClientProfile, CloseReason, ThreadType } from "../dist/index.js";
import { getDefaultHeaders } from "../dist/utils.js";
import { createZaloSimulator } from "./simulator/zalo-simulator.mjs";

const testOptions = { timeout: 6000 };

test("sendDeliveredEvent and sendSeenEvent preserve real metadata including 0 and string ints", testOptions, async (t) => {
    const sim = await createZaloSimulator({ wsNodes: 1 });
    t.after(() => sim.close());
    const { api } = sim.createApi();

    const msgWithZerosAndNums = {
        msgId: "1001",
        cliMsgId: "2001",
        uidFrom: "200001",
        idTo: "100001",
        msgType: "webchat",
        st: 0,
        at: 17,
        cmd: 501,
        ts: "1700000000123",
    };
    const msgMissingFields = {
        msgId: "1002",
        cliMsgId: "2002",
        uidFrom: "200001",
        idTo: "100001",
        msgType: "webchat",
        st: undefined,
        at: "not-a-number",
        cmd: null,
        ts: "",
    };

    await api.sendDeliveredEvent(false, [msgWithZerosAndNums, msgMissingFields], ThreadType.User);
    await api.sendSeenEvent([msgWithZerosAndNums, msgMissingFields], ThreadType.User);

    const deliveredReq = sim.httpRequests.find((r) => r.pathname.includes("/deliveredv2"));
    const seenReq = sim.httpRequests.find((r) => r.pathname.includes("/seenv2"));
    assert.ok(deliveredReq && seenReq);

    const deliveredInfos = JSON.parse(deliveredReq.params.msgInfos);
    const seenInfos = JSON.parse(seenReq.params.msgInfos);
    assert.equal(deliveredInfos.seen, 0);
    assert.equal(seenInfos.senderId, "200001");

    for (const infos of [deliveredInfos, seenInfos]) {
        assert.deepEqual(
            {
                st: infos.data[0].st,
                at: infos.data[0].at,
                cmd: infos.data[0].cmd,
                ts: infos.data[0].ts,
            },
            {
                st: 0,
                at: 17,
                cmd: 501,
                ts: 1700000000123,
            },
        );
        assert.deepEqual(
            {
                st: infos.data[1].st,
                at: infos.data[1].at,
                cmd: infos.data[1].cmd,
                ts: infos.data[1].ts,
            },
            {
                st: -1,
                at: -1,
                cmd: -1,
                ts: -1,
            },
        );
    }
});

test("buildClientProfile aligns HTTP headers and WS handshake accept-language per browser family", testOptions, async (t) => {
    const chromeUA =
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
    const firefoxUA = "Mozilla/5.0 (X11; Linux x86_64; rv:132.0) Gecko/20100101 Firefox/132.0";

    const chromeProfile = buildClientProfile(chromeUA, "vi");
    const chromeSecCh = chromeProfile.secChHeaders();
    assert.equal(chromeProfile.isChromium, true);
    assert.equal(chromeProfile.chromeMajor, "131");
    assert.equal(chromeProfile.platform, "macOS");
    assert.match(chromeSecCh["sec-ch-ua"] ?? "", /Chromium";v="131"/);
    assert.match(chromeProfile.acceptLanguage, /^vi-VN,vi;/);

    const firefoxProfile = buildClientProfile(firefoxUA, "en-US");
    assert.equal(firefoxProfile.isChromium, false);
    assert.deepEqual(firefoxProfile.secChHeaders(), {});
    assert.equal(firefoxProfile.platform, "Linux");
    assert.match(firefoxProfile.acceptLanguage, /^en-US,en;/);

    const sim = await createZaloSimulator({ wsNodes: 1 });
    t.after(() => sim.close());

    const chromeInstance = sim.createApi({ userAgent: chromeUA, language: "vi" });
    const chromeHeaders = await getDefaultHeaders(chromeInstance.ctx, "https://chat1.sim.zalo");
    assert.equal(chromeHeaders["sec-ch-ua"], chromeSecCh["sec-ch-ua"]);
    assert.equal(chromeHeaders["sec-ch-ua-platform"], '"macOS"');
    assert.equal(chromeHeaders["Accept-Language"], chromeProfile.acceptLanguage);

    const ready = once(chromeInstance.listener, "ready");
    chromeInstance.listener.start({ retryOnClose: false });
    t.after(() => chromeInstance.listener.stop());
    await ready;
    assert.equal(sim.handshakeHeaders[0].headers["accept-language"], chromeProfile.acceptLanguage);

    const ffInstance = sim.createApi({ userAgent: firefoxUA, language: "en-US" });
    const ffHeaders = await getDefaultHeaders(ffInstance.ctx, "https://chat1.sim.zalo");
    assert.equal("sec-ch-ua" in ffHeaders, false);
    assert.equal("sec-ch-ua-platform" in ffHeaders, false);
    assert.equal(ffHeaders["Accept-Language"], firefoxProfile.acceptLanguage);
});

test("sendWs writes 2-byte UInt16LE cmd and subCmd without corrupting payload byte 4", testOptions, async (t) => {
    const sim = await createZaloSimulator({ wsNodes: 1 });
    t.after(() => sim.close());
    const { listener } = sim.createApi();

    const ready = once(listener, "ready");
    listener.start({ retryOnClose: false });
    t.after(() => listener.stop());
    await ready;

    listener.sendWs({
        version: 1,
        cmd: 521,
        subCmd: 2,
        data: { probe: "ok", seq: 42 },
    });

    await delay(30);
    assert.equal(sim.wsFrames.length, 1);
    const frame = sim.wsFrames[0];
    assert.equal(frame.version, 1);
    assert.equal(frame.cmd, 521);
    assert.equal(frame.subCmd, 2);
    assert.equal(frame.raw.subarray(4).toString("utf8"), JSON.stringify({ probe: "ok", seq: 42, req_id: frame.json.req_id }));
    assert.deepEqual(frame.json, { probe: "ok", seq: 42, req_id: "req_0" });
});

test("Listener emits burst of encrypted cmd 501 messages strictly in FIFO order", testOptions, async (t) => {
    const sim = await createZaloSimulator({ wsNodes: 1 });
    t.after(() => sim.close());
    const { listener } = sim.createApi();

    const received = [];
    listener.on("message", (msg) => {
        received.push({ msgId: String(msg.data.msgId), text: msg.data.content });
    });

    const ready = once(listener, "ready");
    listener.start({ retryOnClose: false });
    t.after(() => listener.stop());
    await ready;

    const total = 12;
    for (let i = 1; i <= total; i++) {
        await sim.pushMessage({ msgId: String(7000 + i), content: `msg-${i}` }, 0);
    }

    const deadline = Date.now() + 2000;
    while (received.length < total && Date.now() < deadline) {
        await delay(15);
    }

    assert.equal(received.length, total);
    assert.deepEqual(
        received.map((m) => m.text),
        Array.from({ length: total }, (_, i) => `msg-${i + 1}`),
    );
});

test("Listener rotates WS endpoints circularly on rotate_error_codes and resets after reset_endpoint", testOptions, async (t) => {
    const nonRotateRetryCode = 4001;
    const sim = await createZaloSimulator({
        wsNodes: 3,
        rotateErrorCodes: [CloseReason.AbnormalClosure],
        resetEndpointMs: 70,
        closeAndRetryCodes: [CloseReason.AbnormalClosure, nonRotateRetryCode],
        retries: {
            [CloseReason.AbnormalClosure]: { max: 5, times: 15 },
            [nonRotateRetryCode]: { max: 5, times: 15 },
        },
    });
    t.after(() => sim.close());
    const { listener } = sim.createApi();
    listener.on("error", () => {});

    let readyPromise = once(listener, "ready");
    listener.start({ retryOnClose: true, jitter: false });
    t.after(() => listener.stop());
    await readyPromise;
    assert.equal(sim.handshakeHeaders.at(-1).nodeIndex, 0);

    // First abnormal closure -> rotates node 0 -> node 1
    readyPromise = once(listener, "ready");
    sim.nodeConnections[0][0].terminate();
    await readyPromise;
    assert.equal(sim.handshakeHeaders.at(-1).nodeIndex, 1);

    // Second abnormal closure -> rotates node 1 -> node 2
    readyPromise = once(listener, "ready");
    sim.nodeConnections[1][0].terminate();
    await readyPromise;
    assert.equal(sim.handshakeHeaders.at(-1).nodeIndex, 2);

    // Wait longer than reset_endpoint (70ms) so rotateCount resets back to 0
    await delay(120);

    // Non-rotating retry code reconnects using current rotateCount (which was reset to 0)
    readyPromise = once(listener, "ready");
    sim.nodeConnections[2][0].close(nonRotateRetryCode, "drain");
    await readyPromise;
    assert.equal(sim.handshakeHeaders.at(-1).nodeIndex, 0);
});
