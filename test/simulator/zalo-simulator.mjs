import crypto from "node:crypto";
import { once } from "node:events";
import pako from "pako";
import { CookieJar } from "tough-cookie";
import { WebSocketServer } from "ws";
import { API } from "../../dist/apis.js";
import { CloseReason } from "../../dist/apis/listen.js";
import { createContext } from "../../dist/context.js";
import { decodeAES, encodeAES } from "../../dist/utils.js";

const SERVICE_KEYS = [
    "aext",
    "alias",
    "auto_reply",
    "catalog",
    "chat",
    "conversation",
    "file",
    "friend",
    "friend_board",
    "group",
    "group_board",
    "group_cloud_message",
    "group_poll",
    "label",
    "profile",
    "quick_message",
    "reaction",
    "sticker",
    "zimsg",
];

function buildFrameHeader(version, cmd, subCmd) {
    const header = Buffer.allocUnsafe(4);
    header.writeUInt8(version, 0);
    header.writeUInt16LE(cmd, 1);
    header.writeUInt8(subCmd, 3);
    return header;
}

function encodeWsFrame(version, cmd, subCmd, bodyObj) {
    return Buffer.concat([buildFrameHeader(version, cmd, subCmd), Buffer.from(JSON.stringify(bodyObj))]);
}

async function encryptGcmPayload(cipherKeyBase64, payloadObj) {
    const rawKey = Buffer.from(cipherKeyBase64, "base64");
    const cryptoKey = await crypto.webcrypto.subtle.importKey("raw", rawKey, { name: "AES-GCM" }, false, ["encrypt"]);
    const iv = crypto.randomBytes(16);
    const aad = crypto.randomBytes(16);
    const deflated = pako.deflate(Buffer.from(JSON.stringify(payloadObj), "utf8"));
    const encrypted = await crypto.webcrypto.subtle.encrypt(
        { name: "AES-GCM", iv, additionalData: aad, tagLength: 128 },
        cryptoKey,
        deflated,
    );
    const combined = Buffer.concat([iv, aad, Buffer.from(encrypted)]);
    return encodeURIComponent(combined.toString("base64"));
}

function matchesFailure(matcher, req) {
    if (typeof matcher === "function") return matcher(req);
    if (matcher instanceof RegExp) return matcher.test(req.url);
    return req.url.includes(String(matcher));
}

export async function createZaloSimulator(options = {}) {
    const wsNodeCount = Math.max(1, Math.min(3, options.wsNodes ?? 2));
    const autoPong = options.autoPong ?? true;
    const autoHandshake = options.autoHandshake ?? true;
    const uid = options.uid ?? "100001";
    const imei = options.imei ?? "sim-imei-001";
    const secretKey = options.secretKey ?? crypto.randomBytes(32).toString("base64");
    const cipherKey = options.cipherKey ?? crypto.randomBytes(32).toString("base64");

    const servers = [];
    const wsUrls = [];
    const nodeConnections = Array.from({ length: wsNodeCount }, () => []);
    const handshakeHeaders = [];
    const wsFrames = [];
    const httpRequests = [];
    const injectedFailures = [];
    let nextMsgId = 900000;
    let nextIncomingId = 500000;

    for (let nodeIndex = 0; nodeIndex < wsNodeCount; nodeIndex++) {
        const server = new WebSocketServer({ host: "127.0.0.1", port: 0, autoPong });
        servers.push(server);
        await once(server, "listening");
        wsUrls.push(`ws://127.0.0.1:${server.address().port}`);

        server.on("connection", (ws, req) => {
            nodeConnections[nodeIndex].push(ws);
            handshakeHeaders.push({ nodeIndex, headers: { ...req.headers } });
            ws.on("message", (raw) => {
                const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
                const version = buf.length >= 1 ? buf.readUInt8(0) : -1;
                const cmd = buf.length >= 3 ? buf.readUInt16LE(1) : -1;
                const subCmd = buf.length >= 4 ? buf.readUInt8(3) : -1;
                let json = null;
                if (buf.length > 4) {
                    try {
                        json = JSON.parse(buf.subarray(4).toString("utf8"));
                    } catch {}
                }
                wsFrames.push({ nodeIndex, version, cmd, subCmd, raw: buf, json });
            });
            if (autoHandshake) {
                ws.send(encodeWsFrame(1, 1, 1, { key: cipherKey }));
            }
        });
    }

    const zpwServiceMap = new Proxy(
        Object.fromEntries(SERVICE_KEYS.map((key) => [key, [`https://${key}1.sim.zalo`, `https://${key}2.sim.zalo`]])),
        {
            get(target, prop) {
                if (typeof prop === "string" && !(prop in target)) {
                    return [`https://${prop}1.sim.zalo`, `https://${prop}2.sim.zalo`];
                }
                return Reflect.get(target, prop);
            },
        },
    );

    function extractEncryptedParams(url, fetchOptions = {}) {
        const parsedUrl = new URL(url);
        let rawParams = parsedUrl.searchParams.get("params") ?? undefined;
        if (!rawParams && fetchOptions.body instanceof URLSearchParams) {
            rawParams = fetchOptions.body.get("params") ?? undefined;
        } else if (!rawParams && typeof fetchOptions.body === "string") {
            const bodyParams = new URLSearchParams(fetchOptions.body);
            rawParams = bodyParams.get("params") ?? undefined;
        }
        let params = null;
        if (rawParams) {
            try {
                const decrypted = decodeAES(secretKey, rawParams);
                if (decrypted) params = JSON.parse(decrypted);
            } catch {}
        }
        return { parsedUrl, rawParams, params };
    }

    function okEncrypted(innerData) {
        const outer = {
            error_code: 0,
            error_message: "Successful.",
            data: encodeAES(
                secretKey,
                JSON.stringify({
                    error_code: 0,
                    error_message: "Successful.",
                    data: innerData,
                }),
            ),
        };
        return new Response(JSON.stringify(outer), {
            status: 200,
            headers: { "content-type": "application/json" },
        });
    }

    function routeSuccessResponse(req) {
        if (req.pathname.includes("/keepalive")) {
            return new Response(
                JSON.stringify({
                    error_code: 0,
                    error_message: "Successful.",
                    data: { config_vesion: 1 },
                }),
                { status: 200, headers: { "content-type": "application/json" } },
            );
        }
        if (req.pathname.endsWith("/api/message") || req.pathname.includes("/api/message/sms")) {
            return okEncrypted({ msgId: String(nextMsgId++) });
        }
        if (req.pathname.includes("/getprofiles/v2")) {
            const ids = Array.isArray(req.params?.phonebook_id)
                ? req.params.phonebook_id
                : [req.params?.phonebook_id ?? "200001_0"];
            const changed_profiles = {};
            for (const rawId of ids) {
                const uidKey = String(rawId).split("_")[0];
                changed_profiles[String(rawId)] = {
                    userId: uidKey,
                    displayName: `User ${uidKey}`,
                };
            }
            return okEncrypted({
                changed_profiles,
                unchange_profile: [],
            });
        }
        if (req.pathname.includes("/api/friend/profile/get")) {
            return okEncrypted({
                uid: "999001",
                display_name: "Found User",
                zalo_name: "Found User",
            });
        }
        return okEncrypted({ status: 1 });
    }

    async function polyfill(url, fetchOptions = {}) {
        if (fetchOptions?.signal?.aborted) {
            const err = new Error("Aborted");
            err.name = "AbortError";
            throw err;
        }

        const { parsedUrl, rawParams, params } = extractEncryptedParams(url, fetchOptions);
        const req = {
            method: (fetchOptions.method ?? "GET").toUpperCase(),
            url,
            origin: parsedUrl.origin,
            pathname: parsedUrl.pathname,
            headers: { ...(fetchOptions.headers ?? {}) },
            rawParams,
            params,
        };
        httpRequests.push(req);

        for (let i = 0; i < injectedFailures.length; i++) {
            const entry = injectedFailures[i];
            if (!matchesFailure(entry.matcher, req)) continue;
            entry.remaining--;
            if (entry.remaining <= 0) injectedFailures.splice(i, 1);

            const outcome = typeof entry.spec === "function" ? entry.spec(req) : entry.spec;
            if (outcome instanceof Error) throw outcome;
            if (outcome instanceof Response) return outcome;
            const status = outcome?.status ?? 503;
            return new Response(JSON.stringify(outcome?.body ?? { error_code: status }), {
                status,
                headers: { "content-type": "application/json", ...(outcome?.headers ?? {}) },
            });
        }

        return routeSuccessResponse(req);
    }

    function activePeer(nodeIndex) {
        if (typeof nodeIndex === "number") {
            const list = nodeConnections[nodeIndex] ?? [];
            return [...list].reverse().find((ws) => ws.readyState === 1) ?? null;
        }
        for (const list of nodeConnections) {
            const open = [...list].reverse().find((ws) => ws.readyState === 1);
            if (open) return open;
        }
        return null;
    }

    async function waitForConnection(nodeIndex = 0, timeoutMs = 2000) {
        const deadline = Date.now() + timeoutMs;
        while (Date.now() < deadline) {
            const ws = activePeer(nodeIndex);
            if (ws) return ws;
            await new Promise((r) => setTimeout(r, 10));
        }
        throw new Error(`Timed out waiting for WS node ${nodeIndex} connection`);
    }

    async function pushMessage(msgOverrides = {}, nodeIndex) {
        const peer = await waitForConnection(nodeIndex);
        const seq = nextIncomingId++;
        const msg = {
            actionId: "0",
            msgId: String(seq),
            cliMsgId: String(seq * 10),
            msgType: "webchat",
            uidFrom: "200001",
            idTo: uid,
            dName: "Khach",
            ts: String(Date.now()),
            status: 0,
            content: "Xin chao",
            notify: "1",
            ttl: 0,
            userId: uid,
            uin: uid,
            topOut: "0",
            topOutTimeOut: "0",
            topOutImti: "0",
            propertyExt: null,
            paramsExt: { countUnread: 1, containType: 0, platformType: 1 },
            cmd: 501,
            st: 1,
            at: 0,
            realMsgId: String(seq),
            ...msgOverrides,
        };
        const encrypted = await encryptGcmPayload(cipherKey, { data: { msgs: [msg] } });
        peer.send(encodeWsFrame(1, 501, 0, { encrypt: 2, data: encrypted }));
        return msg;
    }

    async function pushDuplicateSession(nodeIndex) {
        const peer = await waitForConnection(nodeIndex);
        peer.send(encodeWsFrame(1, 3000, 0, { encrypt: 0, data: JSON.stringify({ data: {} }) }));
    }

    function injectHttpFailure(matcher, spec, times = 1) {
        injectedFailures.push({ matcher, spec, remaining: Math.max(1, times) });
    }

    function createApi(contextOverrides = {}) {
        const ctx = createContext(contextOverrides.API_TYPE, contextOverrides.API_VERSION);
        ctx.uid = uid;
        ctx.imei = imei;
        ctx.secretKey = secretKey;
        ctx.cookie = new CookieJar();
        ctx.userAgent =
            contextOverrides.userAgent ??
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
        ctx.language = contextOverrides.language ?? "vi";
        ctx.settings = contextOverrides.settings ?? {
            features: {
                sharefile: {},
                socket: {
                    rotate_error_codes: options.rotateErrorCodes ?? [
                        CloseReason.AbnormalClosure,
                        CloseReason.UnsupportedData,
                    ],
                    retries: options.retries ?? {
                        [CloseReason.AbnormalClosure]: { max: 4, times: 15 },
                        [CloseReason.UnsupportedData]: { max: 4, times: 15 },
                    },
                    ping_interval: options.pingIntervalMs ?? 60_000,
                    reset_endpoint: options.resetEndpointMs ?? 0,
                    close_and_retry_codes: options.closeAndRetryCodes ?? [CloseReason.AbnormalClosure],
                },
            },
            keepalive: {
                alway_keepalive: 1,
                keepalive_duration: options.keepAliveDurationMs ?? 120_000,
                time_deactive: options.idleTimeoutMs ?? 300_000,
            },
        };
        ctx.loginInfo = {};
        ctx.extraVer = {};
        ctx.options = {
            ...ctx.options,
            selfListen: false,
            checkUpdate: false,
            logging: false,
            polyfill,
            ...(contextOverrides.options ?? {}),
        };
        const api = new API(ctx, zpwServiceMap, [...wsUrls]);
        api.listener.on("error", () => {});
        return { api, ctx, listener: api.listener };
    }

    async function close() {
        for (const server of servers) {
            for (const client of server.clients) {
                try {
                    client.terminate();
                } catch {}
            }
            await new Promise((resolve) => server.close(resolve));
        }
    }

    return {
        wsUrls,
        zpwServiceMap,
        secretKey,
        cipherKey,
        servers,
        nodeConnections,
        handshakeHeaders,
        wsFrames,
        httpRequests,
        polyfill,
        createApi,
        waitForConnection,
        pushMessage,
        pushDuplicateSession,
        injectHttpFailure,
        close,
    };
}
