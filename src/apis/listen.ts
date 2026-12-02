import EventEmitter from "events";
import WebSocket from "ws";
import { type FriendEvent, initializeFriendEvent, type TFriendEvent } from "../models/FriendEvent.js";
import { type GroupEvent, initializeGroupEvent, type TGroupEvent } from "../models/GroupEvent.js";
import type { Message, TGroupMessage, TMessage, TReaction, Typing } from "../models/index.js";
import { GroupMessage, UserMessage, Reaction, Undo, ThreadType, GroupTyping, UserTyping } from "../models/index.js";
import { decodeEventData, getFriendEventType, getGroupEventType, hasOwn, logger, makeURL } from "../utils.js";
import { ZaloApiError } from "../Errors/ZaloApiError.js";
import type { ContextSession } from "../context.js";
import { type SeenMessage, GroupSeenMessage, UserSeenMessage } from "../models/SeenMessage.js";
import { type DeliveredMessage, UserDeliveredMessage, GroupDeliveredMessage } from "../models/DeliveredMessage.js";
import { buildClientProfile } from "../session/clientProfile.js";

type UploadEventData = {
    fileUrl: string;
    fileId: string;
};

export type WsPayload<T = Record<string, unknown>> = {
    version: number;
    cmd: number;
    subCmd: number;
    data: T;
};

export type WsResponse<T = Record<string, unknown>> = {
    /** 0 when the server accepted the request */
    code: number;
    message: string;
    data: T;
};

/**
 * Raw control event of the "sync from another device" feature (`act_type: "transfer_sync2"`)
 */
export type SyncControlEvent = {
    act: string;
    data: Record<string, unknown>;
};

type PendingRequest = {
    cmd: number;
    resolve: (response: WsResponse) => void;
    reject: (error: Error) => void;
    timer: ReturnType<typeof setTimeout>;
};

export type OnMessageCallback = (message: Message) => unknown;
export type OnClosedCallback = (code: CloseReason, reason: string) => unknown;
export type OnErrorCallback = (error: unknown) => unknown;

export enum CloseReason {
    ManualClosure = 1000,
    AbnormalClosure = 1006,
    DuplicateConnection = 3000,
    KickConnection = 3003,
}

const terminalCloseReasons = new Set([CloseReason.ManualClosure, CloseReason.DuplicateConnection, CloseReason.KickConnection]);

interface ListenerEvents {
    connected: [];
    /** The socket has received its first session key. No key is passed to subscribers. */
    ready: [];
    disconnected: [code: CloseReason, reason: string];
    closed: [code: CloseReason, reason: string];
    error: [error: unknown];
    typing: [typing: Typing];
    message: [message: Message];
    old_messages: [messages: Message[], type: ThreadType];
    seen_messages: [messages: SeenMessage[]];
    delivered_messages: [messages: DeliveredMessage[]];
    reaction: [reaction: Reaction];
    old_reactions: [reactions: Reaction[], isGroup: boolean];
    upload_attachment: [data: UploadEventData];
    undo: [data: Undo];
    friend_event: [data: FriendEvent];
    group_event: [data: GroupEvent];
    cipher_key: [key: string];
    sync_event: [event: SyncControlEvent];
}

export class Listener extends EventEmitter<ListenerEvents> {
    private wsURL: string;
    private cookie: string;
    private userAgent: string;

    private ws: WebSocket | null;
    private connectionGeneration = 0;
    private stopRequested = false;
    private reconnectTimer?: ReturnType<typeof setTimeout>;
    private endpointResetTimer?: ReturnType<typeof setTimeout>;
    private frameQueue: Promise<void> = Promise.resolve();
    private retryCount: Record<
        string,
        {
            count: number;
            max: number;
            times: number[];
        }
    >;
    private rotateCount: number;

    private onConnectedCallback: () => unknown;
    private onClosedCallback: OnClosedCallback;
    private onErrorCallback: OnErrorCallback;
    private onMessageCallback: OnMessageCallback;
    private cipherKey?: string;

    private selfListen;
    private pingInterval?: Timer;

    private id = 0;
    private pendingRequests = new Map<string, PendingRequest>();

    constructor(
        private ctx: ContextSession,
        private urls: string[],
    ) {
        super();
        if (!ctx.cookie) throw new ZaloApiError("Cookie is not available");
        if (!ctx.userAgent) throw new ZaloApiError("User agent is not available");

        this.wsURL = makeURL(this.ctx, this.urls[0], {
            t: Date.now(),
        });
        this.retryCount = {};
        this.rotateCount = 0;

        for (const retry in ctx.settings.features.socket.retries) {
            const { times, max } = ctx.settings.features.socket.retries[retry];
            this.retryCount[retry] = {
                count: 0,
                max: max || 0,
                times: typeof times === "number" ? [times] : times,
            };
        }

        this.cookie = ctx.cookie.getCookieStringSync("https://chat.zalo.me");
        this.userAgent = ctx.userAgent;

        this.selfListen = ctx.options.selfListen;

        this.ws = null;

        this.onConnectedCallback = () => {};
        this.onClosedCallback = () => {};
        this.onErrorCallback = () => {};
        this.onMessageCallback = () => {};
    }

    /**
     * @deprecated Use `on` method instead
     */
    public onConnected(cb: () => unknown) {
        this.onConnectedCallback = cb;
    }

    /**
     * @deprecated Use `on` method instead
     */
    public onClosed(cb: OnClosedCallback) {
        this.onClosedCallback = cb;
    }

    /**
     * @deprecated Use `on` method instead
     */
    public onError(cb: OnErrorCallback) {
        this.onErrorCallback = cb;
    }

    /**
     * @deprecated Use `on` method instead
     */
    public onMessage(cb: OnMessageCallback) {
        this.onMessageCallback = cb;
    }

    private canRetry(code: CloseReason, jitter = true) {
        if (terminalCloseReasons.has(code)) return false;
        if (!this.ctx.settings.features.socket.close_and_retry_codes.includes(code)) return false;
        const retry = this.retryCount[code];
        if (!retry || retry.count >= retry.max) return false;

        const { count, max, times } = retry;
        retry.count++;
        const base = times[Math.min(count, times.length - 1)];
        const retryTime = jitter ? Math.max(1, Math.round(base * (0.75 + Math.random() * 0.5))) : base;
        logger(this.ctx).verbose(`Retry for code ${code} in ${retryTime}ms (${retry.count}/${max})`);

        return retryTime;
    }

    private shouldRotate(code: CloseReason) {
        if (!this.ctx.settings.features.socket.rotate_error_codes.includes(code)) return false;
        return this.urls.length > 1;
    }

    private rotateEndpoint() {
        this.rotateCount = (this.rotateCount + 1) % this.urls.length;
        this.wsURL = makeURL(this.ctx, this.urls[this.rotateCount], {
            t: Date.now(),
        });
        logger(this.ctx).verbose(`Rotating endpoint to ${this.wsURL}`);
    }

    public start({
        retryOnClose = false,
        staleTimeoutMs,
        jitter = true,
    }: { retryOnClose?: boolean; staleTimeoutMs?: number; jitter?: boolean } = {}) {
        if (this.ws) throw new ZaloApiError("Already started");
        this.cancelReconnect();

        this.wsURL = makeURL(this.ctx, this.urls[this.rotateCount], {
            t: Date.now(),
        });
        this.cookie = this.ctx.cookie!.getCookieStringSync("https://chat.zalo.me");
        const profile = buildClientProfile(this.userAgent, this.ctx.language);

        const ws = new WebSocket(this.wsURL, {
            headers: {
                "accept-encoding": "gzip, deflate, br, zstd",
                "accept-language": profile.acceptLanguage,
                "cache-control": "no-cache",
                connection: "Upgrade",
                host: new URL(this.wsURL).host,
                origin: "https://chat.zalo.me",
                pragma: "no-cache",
                "sec-websocket-extensions": "permessage-deflate; client_max_window_bits",
                "sec-websocket-version": "13",
                upgrade: "websocket",
                "user-agent": this.userAgent,
                cookie: this.cookie,
            },
            agent: this.ctx.options.agent
        });
        const generation = ++this.connectionGeneration;
        const isCurrentSocket = () => this.ws === ws;
        let terminalClose: CloseReason | undefined;
        let lastInboundAt = Date.now();
        this.ws = ws;
        this.stopRequested = false;

        ws.on("pong", () => {
            if (isCurrentSocket()) lastInboundAt = Date.now();
        });

        ws.onopen = () => {
            if (!isCurrentSocket()) return;
            lastInboundAt = Date.now();
            this.onConnectedCallback();
            if (isCurrentSocket()) this.emit("connected");
        };

        ws.onclose = (event) => {
            if (generation !== this.connectionGeneration) return;
            const socketCode = terminalClose ?? (event.code as CloseReason);
            const code = this.stopRequested && !terminalCloseReasons.has(socketCode) ? CloseReason.ManualClosure : socketCode;
            const reason = event.reason;
            this.reset();
            this.emit("disconnected", code, reason);
            if (generation !== this.connectionGeneration) return;

            const retry = retryOnClose && !this.stopRequested && this.canRetry(code, jitter);
            if (retry) {
                if (this.shouldRotate(code)) this.rotateEndpoint();
                this.reconnectTimer = setTimeout(() => {
                    this.reconnectTimer = undefined;
                    this.start({ retryOnClose: true, staleTimeoutMs, jitter });
                }, retry);
            } else {
                const finalCode = this.stopRequested && !terminalCloseReasons.has(code) ? CloseReason.ManualClosure : code;
                this.notifyClosed(finalCode, reason);
            }
        };

        ws.onerror = (event) => {
            if (!isCurrentSocket()) return;
            this.onErrorCallback(event);
            if (isCurrentSocket()) this.emit("error", event);
        };

        const processFrame = async (data: Buffer) => {
            if (!isCurrentSocket()) return;
            try {
                const [version, cmd, subCmd] = getHeader(data.subarray(0, 4));
                const dataToDecode = data.subarray(4);
                const decodedData = new TextDecoder("utf-8").decode(dataToDecode);
                if (decodedData.length == 0) return;

                const parsed = JSON.parse(decodedData);

                if (version == 1 && cmd == 3000 && subCmd == 0) {
                    terminalClose = CloseReason.DuplicateConnection;
                    logger(this.ctx).error("Another connection is opened, closing this one");
                    ws.close(terminalClose);
                    return;
                }

                if (version == 1 && cmd == 1 && subCmd == 1 && typeof parsed?.key === "string" && parsed.key.length > 0) {
                    const firstKey = this.cipherKey === undefined;
                    this.cipherKey = parsed.key;

                    if (this.pingInterval) clearInterval(this.pingInterval);

                    const pingMs = this.ctx.settings.features.socket.ping_interval;
                    const staleMs = staleTimeoutMs ?? Math.max(pingMs * 3, 90_000);
                    this.pingInterval = setInterval(() => {
                        if (!isCurrentSocket() || ws.readyState !== WebSocket.OPEN) return;
                        if (Date.now() - lastInboundAt > staleMs) {
                            logger(this.ctx).warn("WebSocket heartbeat timed out, terminating stale connection");
                            if (typeof ws.terminate === "function") ws.terminate();
                            else ws.close(CloseReason.AbnormalClosure);
                            return;
                        }
                        try {
                            if (typeof ws.ping === "function") ws.ping();
                        } catch {
                            // ignore control ping errors; ws.sendWs below or onclose will handle dead sockets
                        }
                        this.sendWs(
                            {
                                version: 1,
                                cmd: 2,
                                subCmd: 1,
                                data: { eventId: Date.now() },
                            },
                            false,
                        );
                    }, pingMs);

                    if (firstKey) {
                        for (const retryKey in this.retryCount) this.retryCount[retryKey].count = 0;
                        if (this.endpointResetTimer) clearTimeout(this.endpointResetTimer);
                        this.endpointResetTimer = undefined;
                        const resetEndpointMs = this.ctx.settings.features.socket.reset_endpoint ?? 0;
                        if (this.rotateCount !== 0 && Number.isFinite(resetEndpointMs) && resetEndpointMs > 0) {
                            this.endpointResetTimer = setTimeout(() => {
                                this.endpointResetTimer = undefined;
                                if (isCurrentSocket()) this.rotateCount = 0;
                            }, resetEndpointMs);
                            this.endpointResetTimer.unref?.();
                        }
                    }
                    this.emit("cipher_key", parsed.key);
                    if (firstKey && isCurrentSocket()) this.emit("ready");
                }

                if (!isCurrentSocket()) return;
                if (this.pendingRequests.size > 0) {
                    await this.resolvePendingRequest(cmd, parsed);
                    if (!isCurrentSocket()) return;
                }

                if (version == 1 && [501, 551].includes(cmd) && subCmd == 0) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const { msgs } = parsedData;
                    for (const msg of msgs) {
                        if (!isCurrentSocket()) return;
                        if (typeof msg.content == "object" && hasOwn(msg.content, "deleteMsg")) {
                            const undoObject = new Undo(this.ctx.uid, msg, false);
                            if (undoObject.isSelf && !this.selfListen) continue;
                            this.emit("undo", undoObject);
                        } else {
                            const messageObject = new UserMessage(this.ctx.uid, msg);
                            if (messageObject.isSelf && !this.selfListen) continue;
                            this.onMessageCallback(messageObject);
                            if (isCurrentSocket()) this.emit("message", messageObject);
                        }
                    }
                }

                if (version == 1 && cmd == 521 && subCmd == 0) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const { groupMsgs } = parsedData;
                    for (const msg of groupMsgs) {
                        if (!isCurrentSocket()) return;
                        if (typeof msg.content == "object" && hasOwn(msg.content, "deleteMsg")) {
                            const undoObject = new Undo(this.ctx.uid, msg, true);
                            if (undoObject.isSelf && !this.selfListen) continue;
                            this.emit("undo", undoObject);
                        } else {
                            const messageObject = new GroupMessage(this.ctx.uid, msg);
                            if (messageObject.isSelf && !this.selfListen) continue;
                            this.onMessageCallback(messageObject);
                            if (isCurrentSocket()) this.emit("message", messageObject);
                        }
                    }
                }

                if (version == 1 && cmd == 601 && subCmd == 0) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const { controls } = parsedData;
                    for (const control of controls) {
                        if (!isCurrentSocket()) return;
                        if (control.content.act_type == "file_done") {
                            const data = {
                                fileUrl: control.content.data.url,
                                fileId: control.content.fileId,
                            };

                            const uploadCallback = this.ctx.uploadCallbacks.get(String(control.content.fileId));
                            if (uploadCallback) uploadCallback(data);
                            this.ctx.uploadCallbacks.delete(String(control.content.fileId));

                            this.emit("upload_attachment", data);
                        } else if (control.content.act_type == "group") {
                            // 31/08/2024
                            // for some reason, Zalo send both join and join_reject event when admin approve join requests
                            // Zalo itself doesn't seem to handle this properly either, so we gonna ignore the join_reject event

                            if (control.content.act == "join_reject") continue;

                            const groupEventData: TGroupEvent =
                                typeof control.content.data == "string"
                                    ? JSON.parse(control.content.data)
                                    : control.content.data;

                            const groupEvent = initializeGroupEvent(
                                this.ctx.uid,
                                groupEventData,
                                getGroupEventType(control.content.act),
                                control.content.act
                            );
                            if (groupEvent.isSelf && !this.selfListen) continue;
                            this.emit("group_event", groupEvent);
                        } else if (control.content.act_type == "fr") {
                            // 28/02/2025
                            // Zalo send both req and req_v2 event when user send friend request
                            // Zalo itself doesn't seem to handle this properly either, so we gonna ignore the req event

                            if (control.content.act == "req") continue;

                            const friendEventData: TFriendEvent =
                                typeof control.content.data == "string"
                                    ? JSON.parse(control.content.data)
                                    : control.content.data;

                            // Handles the case when act is "pin_create" and params is a string
                            if (
                                typeof friendEventData == "object" &&
                                "topic" in friendEventData &&
                                typeof friendEventData.topic == "object" &&
                                "params" in friendEventData.topic
                            ) {
                                friendEventData.topic.params = JSON.parse(`${friendEventData.topic.params}`);
                            }

                            const friendEvent = initializeFriendEvent(
                                this.ctx.uid,
                                typeof friendEventData == "number" ? control.content.data : friendEventData,
                                getFriendEventType(control.content.act),
                            );
                            if (friendEvent.isSelf && !this.selfListen) continue;
                            this.emit("friend_event", friendEvent);
                        } else if (control.content.act_type == "transfer_sync2") {
                            const syncData =
                                typeof control.content.data == "string"
                                    ? JSON.parse(control.content.data)
                                    : control.content.data;

                            this.emit("sync_event", { act: control.content.act, data: syncData ?? {} });
                        }
                    }
                }

                if (cmd == 612) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const { reacts, reactGroups } = parsedData;

                    for (const react of reacts) {
                        react.content = JSON.parse(react.content);
                        const reactionObject = new Reaction(this.ctx.uid, react, false);
                        if (reactionObject.isSelf && !this.selfListen) continue;

                        this.emit("reaction", reactionObject);
                    }

                    for (const reactGroup of reactGroups) {
                        reactGroup.content = JSON.parse(reactGroup.content);
                        const reactionObject = new Reaction(this.ctx.uid, reactGroup, true);
                        if (reactionObject.isSelf && !this.selfListen) continue;

                        this.emit("reaction", reactionObject);
                    }
                }

                if (cmd == 610 || cmd == 611) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const isGroup = cmd == 611;

                    const reacts = parsedData[isGroup ? "reactGroups" : "reacts"] as TReaction[];
                    const reactionObjects = reacts.map((react) => new Reaction(this.ctx.uid, react, isGroup));

                    this.emit("old_reactions", reactionObjects, isGroup);
                }

                if (cmd == 510 && subCmd == 1) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const msgs = parsedData.msgs as TMessage[];
                    const responseMsgs = msgs.map((msg) => new UserMessage(this.ctx.uid, msg));
                    this.emit("old_messages", responseMsgs, ThreadType.User);
                }

                if (cmd == 511 && subCmd == 1) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const groupMsgs = parsedData.groupMsgs as TGroupMessage[];
                    const responseMsgs = groupMsgs.map((msg) => new GroupMessage(this.ctx.uid, msg));
                    this.emit("old_messages", responseMsgs, ThreadType.Group);
                }

                if (cmd == 602 && subCmd == 0) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const { actions } = parsedData;

                    for (const action of actions) {
                        if (action.act_type == "typing") {
                            const data = JSON.parse(`{${action.data}}`);
                            if (action.act == "typing") {
                                const typingObject = new UserTyping(data);
                                this.emit("typing", typingObject);
                            } else if (action.act == "gtyping") {
                                // 26/02/2025
                                // For a group with only two people, Zalo doesn't send a typing event.

                                const typingObject = new GroupTyping(data);
                                this.emit("typing", typingObject);
                            }
                        }
                    }
                }

                if (cmd == 502 && subCmd == 0) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const { delivereds: deliveredMsgs, seens: seenMsgs } = parsedData;

                    if (Array.isArray(deliveredMsgs) && deliveredMsgs.length > 0) {
                        const deliveredObjects = deliveredMsgs.map((delivered) => new UserDeliveredMessage(delivered));
                        this.emit("delivered_messages", deliveredObjects);
                    }

                    if (Array.isArray(seenMsgs) && seenMsgs.length > 0) {
                        const seenObjects = seenMsgs.map((seen) => new UserSeenMessage(seen));
                        this.emit("seen_messages", seenObjects);
                    }
                }

                if (cmd == 522 && subCmd == 0) {
                    const parsedData = (await decodeEventData(parsed, this.cipherKey)).data;
                    if (!isCurrentSocket()) return;
                    const { delivereds: deliveredMsgs, groupSeens: groupSeenMsgs } = parsedData;

                    if (Array.isArray(deliveredMsgs) && deliveredMsgs.length > 0) {
                        let deliveredObjects = deliveredMsgs.map(
                            (delivered) => new GroupDeliveredMessage(this.ctx.uid, delivered),
                        );
                        if (!this.selfListen)
                            deliveredObjects = deliveredObjects.filter((delivered) => !delivered.isSelf);
                        this.emit("delivered_messages", deliveredObjects);
                    }

                    if (Array.isArray(groupSeenMsgs) && groupSeenMsgs.length > 0) {
                        let seenObjects = groupSeenMsgs.map((seen) => new GroupSeenMessage(this.ctx.uid, seen));
                        if (!this.selfListen) seenObjects = seenObjects.filter((seen) => !seen.isSelf);
                        this.emit("seen_messages", seenObjects);
                    }
                }
            } catch (error) {
                if (!isCurrentSocket()) return;
                this.onErrorCallback(error);
                if (isCurrentSocket()) this.emit("error", error);
            }
        };

        ws.onmessage = (event) => {
            const { data } = event;
            if (!isCurrentSocket()) return;
            lastInboundAt = Date.now();
            if (!(data instanceof Buffer)) return;
            // Một khung lỗi (kể cả lỗi ném ra từ hàm báo lỗi) không được làm kẹt cả hàng: các khung sau vẫn phải xử lý.
            this.frameQueue = this.frameQueue
                .then(() => processFrame(data))
                .catch((error) => logger(this.ctx).error("WebSocket frame handler failed:", error));
        };
    }

    public stop() {
        this.stopRequested = true;
        const waitingToReconnect = this.reconnectTimer !== undefined;
        this.cancelReconnect();

        const ws = this.ws;
        if (ws) {
            this.reset();
            ws.close(CloseReason.ManualClosure);
        } else if (waitingToReconnect) {
            this.notifyClosed(CloseReason.ManualClosure, "");
        }
    }

    public sendWs(payload: WsPayload, requireId: boolean = true) {
        if (this.ws) {
            if (requireId) payload.data["req_id"] = `req_${this.id++}`;

            const encodedData = new TextEncoder().encode(JSON.stringify(payload.data));
            const dataLength = encodedData.length;

            const data = Buffer.allocUnsafe(4 + dataLength);
            data.writeUInt8(payload.version, 0);
            data.writeUInt16LE(payload.cmd, 1);
            data.writeUInt8(payload.subCmd, 3);
            data.set(encodedData, 4);

            this.ws.send(data);
        }
    }

    /**
     * Send a request through the websocket and wait for the response of the server.
     *
     * Only for commands that Zalo answers with the same `cmd` and echoes the request id back
     * (e.g. 590, 591, 592 of the sync feature).
     *
     * @param cmd command number
     * @param subCmd sub command number
     * @param data request data
     * @param timeout time to wait for the response, in milliseconds
     *
     * @throws {ZaloApiError} if the listener is not started, the request timed out or the connection closed
     */
    public sendRequest<T = Record<string, unknown>>(
        cmd: number,
        subCmd: number,
        data: Record<string, unknown>,
        timeout: number = 10_000,
    ): Promise<WsResponse<T>> {
        return new Promise((resolve, reject) => {
            if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
                return reject(new ZaloApiError("Listener is not connected, call `api.listener.start()` first"));
            }

            const reqId = `req_${this.id++}`;
            const timer = setTimeout(() => {
                this.pendingRequests.delete(reqId);
                reject(new ZaloApiError(`Request timed out (cmd ${cmd})`));
            }, timeout);

            this.pendingRequests.set(reqId, {
                cmd,
                resolve: resolve as (response: WsResponse) => void,
                reject,
                timer,
            });
            this.sendWs({ version: 1, cmd, subCmd, data: { data, reqId } }, false);
        });
    }

    private async resolvePendingRequest(cmd: number, parsed: Record<string, unknown>) {
        const candidates = [...this.pendingRequests.entries()].filter(([, pending]) => pending.cmd == cmd);
        if (candidates.length == 0) return;

        let decoded: Record<string, unknown> = parsed;
        if (typeof parsed.data == "string" && typeof parsed.encrypt == "number") {
            decoded = (await decodeEventData(parsed, this.cipherKey)) ?? {};
        }

        const inner = (typeof decoded.data == "object" && decoded.data !== null ? decoded.data : decoded) as Record<
            string,
            unknown
        >;
        const reqId = [inner.reqId, decoded.reqId, parsed.reqId].find((id) => typeof id == "string") as
            | string
            | undefined;

        // responses normally echo the request id, fall back to the oldest request of this command otherwise
        const entry = reqId ? candidates.find(([id]) => id == reqId) : candidates[0];
        if (!entry) return;

        const [id, pending] = entry;
        if (this.pendingRequests.get(id) !== pending) return;
        clearTimeout(pending.timer);
        this.pendingRequests.delete(id);

        const code = Number(decoded.error_code ?? parsed.error_code ?? 0) || 0;
        const message = String(decoded.error_message ?? parsed.error_message ?? "");
        pending.resolve({ code, message, data: inner });
    }

    /**
     * Request old messages
     *
     * @param lastMsgId
     */
    public requestOldMessages(threadType: ThreadType, lastMsgId: string | null = null) {
        const payload = {
            version: 1,
            cmd: threadType === ThreadType.User ? 510 : 511,
            subCmd: 1,
            data: { first: true, lastId: lastMsgId, preIds: [] },
        };
        this.sendWs(payload);
    }

    /**
     * Request old messages
     *
     * @param lastMsgId
     */
    public requestOldReactions(threadType: ThreadType, lastMsgId: string | null = null) {
        const payload = {
            version: 1,
            cmd: threadType === ThreadType.User ? 610 : 611,
            subCmd: 1,
            data: { first: true, lastId: lastMsgId, preIds: [] },
        };
        this.sendWs(payload);
    }

    private cancelReconnect() {
        if (this.reconnectTimer !== undefined) clearTimeout(this.reconnectTimer);
        this.reconnectTimer = undefined;
    }

    private notifyClosed(code: CloseReason, reason: string) {
        const generation = this.connectionGeneration;
        this.onClosedCallback(code, reason);
        if (generation === this.connectionGeneration) this.emit("closed", code, reason);
    }

    private reset() {
        this.ws = null;
        this.cipherKey = undefined;
        this.frameQueue = Promise.resolve();
        if (this.pingInterval) clearInterval(this.pingInterval);
        this.pingInterval = undefined;
        if (this.endpointResetTimer) clearTimeout(this.endpointResetTimer);
        this.endpointResetTimer = undefined;

        for (const [id, pending] of this.pendingRequests) {
            clearTimeout(pending.timer);
            pending.reject(new ZaloApiError(`Connection closed before the response arrived (cmd ${pending.cmd})`));
            this.pendingRequests.delete(id);
        }
    }
}

function getHeader(buffer: Buffer) {
    if (buffer.byteLength < 4) {
        throw new ZaloApiError("Invalid header");
    }

    return [buffer[0], buffer.readUInt16LE(1), buffer[3]];
}
