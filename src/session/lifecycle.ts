import EventEmitter from "events";
import type { API } from "../apis.js";
import { MAX_MESSAGES_PER_SEND } from "../context.js";
import { ThreadType } from "../models/Enum.js";
import type { Message } from "../models/Message.js";
import type { SendDeliveredEventMessageParams } from "../apis/sendDeliveredEvent.js";

export type SessionPresenceState = "active" | "idle";

export type SessionLifecycleOptions = {
    keepAlive?: boolean;
    keepAliveIntervalMs?: number;
    presence?: boolean;
    idleTimeoutMs?: number;
    autoDelivered?: boolean;
    deliveredDelayMs?: [number, number];
    now?: () => number;
    random?: () => number;
};

type LifecycleEvents = {
    keepalive: [response: unknown];
    keepalive_error: [error: unknown];
    presence: [state: SessionPresenceState];
    delivered: [threadId: string, count: number];
    seen: [threadId: string, count: number];
    error: [error: unknown];
};

function resolveDurationMs(raw: unknown, fallbackMs: number, minMs: number, maxMs: number): number {
    if (typeof raw !== "number" || !Number.isFinite(raw) || raw <= 0) return fallbackMs;
    const asMs = raw <= 3600 ? raw * 1000 : raw;
    return Math.min(maxMs, Math.max(minMs, Math.round(asMs)));
}

function toReceiptParams(m: Message): SendDeliveredEventMessageParams | null {
    const data = m.data;
    if (!data || data.msgId == null || data.cliMsgId == null || data.uidFrom == null || data.idTo == null) {
        return null;
    }
    return {
        msgId: String(data.msgId),
        cliMsgId: String(data.cliMsgId),
        uidFrom: String(data.uidFrom),
        idTo: String(data.idTo),
        msgType: String(data.msgType ?? "webchat"),
        st: typeof data.st === "number" ? data.st : 0,
        at: typeof data.at === "number" ? data.at : 0,
        cmd: typeof data.cmd === "number" ? data.cmd : 0,
        ts: data.ts ?? Date.now(),
    };
}

export class SessionLifecycle extends EventEmitter<LifecycleEvents> {
    private keepAliveEnabled: boolean;
    private keepAliveIntervalMs: number;
    private presenceEnabled: boolean;
    private idleTimeoutMs: number;
    private autoDeliveredEnabled: boolean;
    private deliveredDelayMs: [number, number];
    private now: () => number;
    private random: () => number;

    private started = false;
    private connected = false;
    private presenceState: SessionPresenceState = "active";
    private lastActivityAt: number;

    private keepAliveTimer?: ReturnType<typeof setTimeout>;
    private idleTimer?: ReturnType<typeof setInterval>;
    private deliveredTimers = new Map<string, ReturnType<typeof setTimeout>>();
    private pendingDelivered = new Map<string, SendDeliveredEventMessageParams[]>();
    private unseenByThread = new Map<string, SendDeliveredEventMessageParams[]>();

    private onReadyHandler = () => {
        this.connected = true;
        this.lastActivityAt = this.now();
        this.scheduleKeepAlive();
        this.ensureIdleTimer();
    };

    private onDisconnectedHandler = () => {
        this.connected = false;
        this.clearKeepAliveTimer();
    };

    private onClosedHandler = () => {
        this.connected = false;
        this.clearKeepAliveTimer();
        this.clearIdleTimer();
    };

    private onMessageHandler = (m: Message) => {
        if (m.type !== ThreadType.User || m.isSelf) return;
        void this.markActivity();
        const params = toReceiptParams(m);
        if (!params) return;

        const unseen = this.unseenByThread.get(m.threadId) ?? [];
        unseen.push(params);
        if (unseen.length > 20) unseen.shift();
        this.unseenByThread.set(m.threadId, unseen);
        if (this.unseenByThread.size > 200) {
            const oldest = this.unseenByThread.keys().next().value;
            if (oldest !== undefined) this.unseenByThread.delete(oldest);
        }

        if (!this.autoDeliveredEnabled) return;
        const batch = this.pendingDelivered.get(m.threadId) ?? [];
        batch.push(params);
        this.pendingDelivered.set(m.threadId, batch);
        if (!this.deliveredTimers.has(m.threadId)) {
            const [minD, maxD] = this.deliveredDelayMs;
            const delay = Math.max(1, Math.round(minD + this.random() * Math.max(0, maxD - minD)));
            const timer = setTimeout(() => {
                this.deliveredTimers.delete(m.threadId);
                void this.flushDelivered(m.threadId);
            }, delay);
            timer.unref?.();
            this.deliveredTimers.set(m.threadId, timer);
        }
    };

    constructor(
        private api: API,
        options: SessionLifecycleOptions = {},
    ) {
        super();
        const ctx = api.getContext();
        const serverKeepalive = ctx.settings?.keepalive;

        this.keepAliveEnabled = options.keepAlive ?? true;
        this.keepAliveIntervalMs = options.keepAliveIntervalMs !== undefined
            ? Math.max(10, options.keepAliveIntervalMs)
            : resolveDurationMs(serverKeepalive?.keepalive_duration, 120_000, 30_000, 600_000);
        this.presenceEnabled = options.presence ?? true;
        this.idleTimeoutMs = options.idleTimeoutMs !== undefined
            ? Math.max(10, options.idleTimeoutMs)
            : resolveDurationMs(serverKeepalive?.time_deactive, 300_000, 60_000, 1_800_000);
        this.autoDeliveredEnabled = options.autoDelivered ?? true;
        this.deliveredDelayMs = options.deliveredDelayMs ?? [400, 1200];
        this.now = options.now ?? Date.now;
        this.random = options.random ?? Math.random;
        this.lastActivityAt = this.now();
    }

    public start() {
        if (this.started) return;
        this.started = true;
        this.api.listener.on("ready", this.onReadyHandler);
        this.api.listener.on("disconnected", this.onDisconnectedHandler);
        this.api.listener.on("closed", this.onClosedHandler);
        this.api.listener.on("message", this.onMessageHandler);
    }

    public stop() {
        if (!this.started) return;
        this.started = false;
        this.connected = false;
        this.api.listener.off("ready", this.onReadyHandler);
        this.api.listener.off("disconnected", this.onDisconnectedHandler);
        this.api.listener.off("closed", this.onClosedHandler);
        this.api.listener.off("message", this.onMessageHandler);
        this.clearKeepAliveTimer();
        this.clearIdleTimer();
        for (const timer of this.deliveredTimers.values()) clearTimeout(timer);
        this.deliveredTimers.clear();
        this.pendingDelivered.clear();
    }

    public getPresenceState(): SessionPresenceState {
        return this.presenceState;
    }

    public async markActivity() {
        this.lastActivityAt = this.now();
        if (!this.started || !this.presenceEnabled || !this.connected) return;
        if (this.presenceState === "active") return;
        this.presenceState = "active";
        this.emit("presence", "active");
        try {
            await this.api.updateActiveStatus(true);
        } catch (err) {
            this.emit("error", err);
        }
    }

    public async markThreadSeen(threadId: string): Promise<boolean> {
        await this.markActivity();
        const timer = this.deliveredTimers.get(threadId);
        if (timer) {
            clearTimeout(timer);
            this.deliveredTimers.delete(threadId);
        }
        this.pendingDelivered.delete(threadId);

        const msgs = this.unseenByThread.get(threadId);
        if (!msgs || msgs.length === 0) return false;
        this.unseenByThread.delete(threadId);

        for (let i = 0; i < msgs.length; i += MAX_MESSAGES_PER_SEND) {
            const chunk = msgs.slice(i, i + MAX_MESSAGES_PER_SEND);
            await this.api.sendSeenEvent(chunk, ThreadType.User);
        }
        this.emit("seen", threadId, msgs.length);
        return true;
    }

    private clearKeepAliveTimer() {
        if (this.keepAliveTimer) {
            clearTimeout(this.keepAliveTimer);
            this.keepAliveTimer = undefined;
        }
    }

    private clearIdleTimer() {
        if (this.idleTimer) {
            clearInterval(this.idleTimer);
            this.idleTimer = undefined;
        }
    }

    private scheduleKeepAlive() {
        this.clearKeepAliveTimer();
        if (!this.started || !this.keepAliveEnabled || !this.connected) return;
        const jitter = 0.85 + this.random() * 0.3;
        const waitMs = Math.max(5, Math.round(this.keepAliveIntervalMs * jitter));
        this.keepAliveTimer = setTimeout(() => {
            this.keepAliveTimer = undefined;
            void this.runKeepAlive();
        }, waitMs);
        this.keepAliveTimer.unref?.();
    }

    private async runKeepAlive() {
        if (!this.started || !this.keepAliveEnabled || !this.connected) return;
        const scheduler = this.api.getContext().options.scheduler;
        if (!scheduler?.isInCooldown()) {
            try {
                const res = await this.api.keepAlive();
                this.emit("keepalive", res);
            } catch (err) {
                this.emit("keepalive_error", err);
            }
        }
        this.scheduleKeepAlive();
    }

    private ensureIdleTimer() {
        this.clearIdleTimer();
        if (!this.started || !this.presenceEnabled || !this.connected) return;
        const checkMs = Math.max(5, Math.min(30_000, Math.round(this.idleTimeoutMs / 3)));
        this.idleTimer = setInterval(() => {
            if (!this.started || !this.connected || this.presenceState === "idle") return;
            if (this.now() - this.lastActivityAt < this.idleTimeoutMs) return;
            this.presenceState = "idle";
            this.emit("presence", "idle");
            void this.api.updateActiveStatus(false).catch((err) => this.emit("error", err));
        }, checkMs);
        this.idleTimer.unref?.();
    }

    private async flushDelivered(threadId: string) {
        const msgs = this.pendingDelivered.get(threadId);
        this.pendingDelivered.delete(threadId);
        if (!this.started || !msgs || msgs.length === 0) return;
        try {
            for (let i = 0; i < msgs.length; i += MAX_MESSAGES_PER_SEND) {
                await this.api.sendDeliveredEvent(false, msgs.slice(i, i + MAX_MESSAGES_PER_SEND), ThreadType.User);
            }
            this.emit("delivered", threadId, msgs.length);
        } catch (err) {
            this.emit("error", err);
        }
    }
}

export function createSessionLifecycle(api: API, options?: SessionLifecycleOptions): SessionLifecycle {
    return new SessionLifecycle(api, options);
}
