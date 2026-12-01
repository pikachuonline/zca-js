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
    const context = {
        API_TYPE: 30,
        API_VERSION: 1,
        secretKey: ctx.secretKey,
        language: "vi",
        userAgent: "test",
        options: { logging: false, polyfill: async () => json({ error_code: 216, error_message: "refused" }) },
    };
    const findUser = findUserFactory(context, { zpwServiceMap: { friend: ["https://example.invalid"] } });
    await assert.rejects(findUser("0123456789"), { name: "ZcaApiError", code: 216, providerCode: 216, status: 200, phase: "provider" });
});
