import { test } from "node:test";
import assert from "node:assert/strict";
import { ZaloApiError } from "../dist/Errors/ZaloApiError.js";
import { request, resolveResponse, encodeAES } from "../dist/utils.js";

const ctx = { options: { logging: false }, secretKey: Buffer.alloc(16, 1).toString("base64") };
const json = (data) => Response.json(data);

test("HTTP response keeps status and raw Retry-After without consuming a potentially sensitive body", async () => {
    const response = new Response("private response", { status: 429, headers: { "Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT" } });
    await assert.rejects(resolveResponse(ctx, response), (err) => {
        assert.ok(err instanceof ZaloApiError);
        assert.equal(err.name, "ZcaApiError");
        assert.equal(err.message, "Request failed with status code 429");
        assert.equal(err.status, 429);
        assert.equal(err.retryAfter, "Wed, 21 Oct 2026 07:28:00 GMT");
        assert.equal(err.phase, "http");
        assert.equal(err.providerCode, undefined);
        assert.equal(err.code, null);
        assert.equal(response.bodyUsed, false);
        return true;
    });
});

test("provider rejections are identified at either response envelope", async () => {
    const rejection = { error_message: "blocked", error_code: 122 };
    const encrypted = encodeAES(ctx.secretKey, JSON.stringify(rejection));
    for (const res of [json(rejection), json({ error_code: 0, data: encrypted })]) {
        await assert.rejects(resolveResponse(ctx, res), {
            message: "blocked",
            name: "ZcaApiError",
            phase: "provider",
            status: 200,
            code: 122,
            providerCode: 122,
        });
    }
});

test("bad JSON, envelope, or decrypted response has a response error with a non-serialized cause", async () => {
    for (const response of [new Response("not-json"), json({}), json({ error_code: 0, data: "bad" })]) {
        await assert.rejects(resolveResponse(ctx, response), (err) => {
            assert.equal(err.phase, "response");
            assert.equal(err.message, "Failed to parse response data");
            assert.equal(err.status, 200);
            assert.equal(err.code, null);
            assert.ok(err.cause instanceof Error);
            assert.equal(Object.keys(err).includes("cause"), false);
            return true;
        });
    }
});

test("preserves the transport cause and message and only calls the configured fetch once", async () => {
    const cause = new TypeError("fetch failed", { cause: new Error("socket closed") });
    let calls = 0;
    const transport = async () => { calls++; throw cause; };
    const context = { options: { polyfill: transport }, userAgent: "test" };
    await assert.rejects(request(context, "https://example.invalid"), (err) => {
        assert.ok(err instanceof ZaloApiError);
        assert.equal(err.phase, "transport");
        assert.equal(err.message, cause.message);
        assert.equal(err.cause, cause);
        assert.equal(err.status, undefined);
        assert.equal(err.providerCode, undefined);
        return true;
    });
    assert.equal(calls, 1);
});

test("findUser propagates the provider rejection, including the existing error 216", async () => {
    const { findUserFactory } = await import("../dist/apis/findUser.js");
    const requested = [];
    const context = {
        API_TYPE: 30,
        API_VERSION: 1,
        secretKey: ctx.secretKey,
        language: "vi",
        userAgent: "test",
        options: {
            logging: false,
            polyfill: async (url) => {
                requested.push(url);
                return json({ error_code: 216, error_message: "refused" });
            },
        },
    };
    const findUser = findUserFactory(context, { zpwServiceMap: { friend: ["https://example.invalid"] } });
    await assert.rejects(findUser("0123456789"), { name: "ZcaApiError", code: 216, providerCode: 216, status: 200, phase: "provider" });
    assert.equal(new URL(requested[0]).searchParams.getAll("params").length, 1);
});

test("body-read abort/timeout/network failure after HTTP 200 is classified as transport, not response", async () => {
    for (const cause of [
        new DOMException("aborted", "AbortError"),
        new DOMException("timed out", "TimeoutError"),
        new TypeError("terminated"),
    ]) {
        const res = {
            ok: true,
            status: 200,
            headers: new Headers(),
            async text() {
                throw cause;
            },
        };
        await assert.rejects(resolveResponse(ctx, res), (err) => {
            assert.equal(err.phase, "transport");
            assert.equal(err.status, 200);
            assert.equal(err.cause, cause);
            return true;
        });
    }
});

test("redirect strips body, resolves relative URL, refreshes Cookie across origins, preserves Referer, and enforces max hops", async () => {
    const seen = [];
    const transport = async (url, options) => {
        seen.push({ url, options });
        if (seen.length === 1) {
            return new Response(null, {
                status: 302,
                headers: {
                    location: "https://chat.zalo.me/index.html",
                    "set-cookie": "zpsid=fresh; Domain=.zalo.me; Path=/",
                },
            });
        }
        return new Response("ok", { status: 200 });
    };
    const context = { options: { logging: false, polyfill: transport }, userAgent: "test" };
    const res = await request(context, "https://id.zalo.me/account/checksession", { method: "POST", body: "a=1" });
    assert.equal(res.status, 200);
    assert.equal(seen.length, 2);
    assert.equal(seen[1].options.method, "GET");
    assert.equal("body" in seen[1].options, false);
    assert.equal(seen[1].options.headers.Referer, "https://id.zalo.me/");
    assert.match(seen[1].options.headers.Cookie, /zpsid=fresh/);

    let loopCalls = 0;
    const loopCtx = {
        options: {
            logging: false,
            polyfill: async () => {
                loopCalls++;
                return new Response(null, { status: 302, headers: { location: "/next" } });
            },
        },
        userAgent: "test",
    };
    await assert.rejects(request(loopCtx, "https://example.invalid/start"), {
        name: "ZcaApiError",
        phase: "http",
        message: "Too many redirects",
    });
    assert.equal(loopCalls, 6);
});

test("login and getServerInfo classify HTTP and provider errors with phase and status", async () => {
    const { login, getServerInfo } = await import("../dist/apis/login.js");
    const baseCtx = (polyfill) => ({
        API_TYPE: 30,
        API_VERSION: 695,
        imei: "imei-test",
        language: "vi",
        userAgent: "test",
        options: { logging: false, polyfill },
    });
    await assert.rejects(
        login(baseCtx(async () => new Response("nope", { status: 503, headers: { "Retry-After": "12" } })), true),
        { name: "ZcaApiError", phase: "http", status: 503, retryAfter: "12" },
    );
    await assert.rejects(
        getServerInfo(baseCtx(async () => json({ error_code: -10, error_message: "invalid session" })), true),
        { name: "ZcaApiError", phase: "provider", status: 200, providerCode: -10 },
    );
});

test("loginQR rejects cleanly with ZaloApiLoginQRDeclined when callback does not retry or abort", async () => {
    const { loginQR, LoginQRCallbackEventType } = await import("../dist/apis/loginQR.js");
    const { ZaloApiLoginQRDeclined } = await import("../dist/Errors/ZaloApiLoginQRDeclined.js");
    const polyfill = async (url) => {
        if (url.includes("/account?")) {
            return new Response('<script src="https://stc-zlogin.zdn.vn/main-1.0.0.js"></script>', { status: 200 });
        }
        if (url.includes("/qr/generate")) {
            return json({
                error_code: 0,
                data: { code: "c1", image: "data:image/png;base64,AAAA", options: { enabledCheckOCR: false, enabledMultiLayer: false }, token: "t1" },
            });
        }
        if (url.includes("/qr/waiting-scan")) {
            return json({ error_code: 0, data: { avatar: "", display_name: "Tester" } });
        }
        if (url.includes("/qr/waiting-confirm")) {
            return json({ error_code: -13, data: null, error_message: "declined" });
        }
        return json({ error_code: 0, data: {} });
    };
    const events = [];
    const context = { options: { logging: false, polyfill } };
    await assert.rejects(
        loginQR(context, { userAgent: "Mozilla/5.0 Chrome/130.0.0.0" }, (e) => {
            events.push(e.type);
        }),
        ZaloApiLoginQRDeclined,
    );
    assert.ok(events.includes(LoginQRCallbackEventType.QRCodeDeclined));
});
