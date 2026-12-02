import { AsyncResource } from "node:async_hooks";
import { ZaloApiError } from "../Errors/ZaloApiError.js";

export type RequestPriority = "high" | "normal" | "low";

export type SessionSchedulerOptions = {
    maxConcurrency?: number;
    minGapMs?: number;
    maxDelayMultiplier?: number;
    defaultCooldownMs?: number;
    failFastOnCooldown?: boolean;
    now?: () => number;
    random?: () => number;
};

type QueueEntry<T> = {
    priority: RequestPriority;
    fn: () => Promise<T>;
    resolve: (value: T | PromiseLike<T>) => void;
    reject: (reason?: unknown) => void;
    signal?: AbortSignal;
    cleanupAbort?: () => void;
};

const PRIORITY_ORDER: RequestPriority[] = ["high", "normal", "low"];
const MAX_COOLDOWN_MS = 3_600_000;

export function parseRetryAfter(header: string | undefined, nowMs = Date.now()): number | null {
    if (typeof header !== "string") return null;
    const trimmed = header.trim();
    if (!trimmed) return null;
    if (/^\d+$/.test(trimmed)) {
        const ms = Number(trimmed) * 1000;
        return Number.isFinite(ms) ? Math.min(MAX_COOLDOWN_MS, Math.max(0, ms)) : null;
    }
    const parsedDate = Date.parse(trimmed);
    if (!Number.isFinite(parsedDate)) return null;
    return Math.min(MAX_COOLDOWN_MS, Math.max(0, parsedDate - nowMs));
}

export class SessionScheduler {
    private maxConcurrency: number;
    private minGapMs: number;
    private maxDelayMultiplier: number;
    private defaultCooldownMs: number;
    private failFastOnCooldown: boolean;
    private now: () => number;
    private random: () => number;

    private active = 0;
    private lastDispatchAt = -Infinity;
    private cooldownUntil = 0;
    private delayMultiplier = 1;
    private drainTimer?: ReturnType<typeof setTimeout>;
    private queues: Record<RequestPriority, QueueEntry<unknown>[]> = {
        high: [],
        normal: [],
        low: [],
    };

    constructor(options: SessionSchedulerOptions = {}) {
        this.maxConcurrency = Math.max(1, options.maxConcurrency ?? 2);
        this.minGapMs = Math.max(0, options.minGapMs ?? 0);
        this.maxDelayMultiplier = Math.max(1, options.maxDelayMultiplier ?? 4);
        this.defaultCooldownMs = Math.max(1000, options.defaultCooldownMs ?? 60_000);
        this.failFastOnCooldown = options.failFastOnCooldown ?? false;
        this.now = options.now ?? Date.now;
        this.random = options.random ?? Math.random;
    }

    public isInCooldown(): boolean {
        return this.now() < this.cooldownUntil;
    }

    public getStats() {
        return {
            active: this.active,
            queued: this.queues.high.length + this.queues.normal.length + this.queues.low.length,
            delayMultiplier: this.delayMultiplier,
            cooldownRemainingMs: Math.max(0, this.cooldownUntil - this.now()),
        };
    }

    public onRateLimited(retryAfterHeader?: string) {
        const current = this.now();
        const parsed = parseRetryAfter(retryAfterHeader, current);
        const waitMs = parsed !== null ? parsed : this.defaultCooldownMs;
        this.cooldownUntil = Math.max(this.cooldownUntil, current + waitMs);
        this.delayMultiplier = Math.min(this.maxDelayMultiplier, this.delayMultiplier * 2);
        this.reschedulePump();
    }

    public onTransientFailure() {
        this.delayMultiplier = Math.min(this.maxDelayMultiplier, Number((this.delayMultiplier * 1.25).toFixed(4)));
    }

    public onSuccess() {
        this.delayMultiplier = Math.max(1, Number((this.delayMultiplier - 0.05).toFixed(4)));
    }

    public schedule<T>(
        fn: () => Promise<T>,
        options: { priority?: RequestPriority; signal?: AbortSignal } = {},
    ): Promise<T> {
        const priority = options.priority ?? "normal";
        const signal = options.signal;
        if (signal?.aborted) {
            return Promise.reject(signal.reason);
        }

        const cooldownRemaining = this.cooldownUntil - this.now();
        if (cooldownRemaining > 0 && (priority === "low" || this.failFastOnCooldown)) {
            return Promise.reject(this.cooldownError(cooldownRemaining));
        }

        return new Promise<T>((resolve, reject) => {
            // Việc xếp hàng chạy sau, từ trong việc khác: giữ ngữ cảnh async của người gọi (AsyncLocalStorage, thời hạn).
            const entry: QueueEntry<T> = { priority, fn: AsyncResource.bind(fn), resolve, reject, signal };
            if (signal) {
                const onAbort = () => {
                    this.removeEntry(entry as QueueEntry<unknown>);
                    reject(signal.reason);
                };
                signal.addEventListener("abort", onAbort, { once: true });
                entry.cleanupAbort = () => signal.removeEventListener("abort", onAbort);
            }
            this.queues[priority].push(entry as QueueEntry<unknown>);
            this.pump();
        });
    }

    public clear() {
        if (this.drainTimer) {
            clearTimeout(this.drainTimer);
            this.drainTimer = undefined;
        }
        const err = new ZaloApiError("Session scheduler cleared", undefined, { phase: "transport" });
        for (const p of PRIORITY_ORDER) {
            while (this.queues[p].length > 0) {
                const entry = this.queues[p].shift()!;
                entry.cleanupAbort?.();
                entry.reject(err);
            }
        }
    }

    private cooldownError(remainingMs: number) {
        return new ZaloApiError("Session scheduler is in rate-limit cooldown", undefined, {
            phase: "http",
            status: 429,
            retryAfter: String(Math.max(1, Math.ceil(remainingMs / 1000))),
        });
    }

    private removeEntry(entry: QueueEntry<unknown>) {
        const list = this.queues[entry.priority];
        const idx = list.indexOf(entry);
        if (idx !== -1) list.splice(idx, 1);
    }

    private rejectCooldownItems(remainingMs: number) {
        const prioritiesToReject: RequestPriority[] = this.failFastOnCooldown ? PRIORITY_ORDER : ["low"];
        for (const p of prioritiesToReject) {
            while (this.queues[p].length > 0) {
                const entry = this.queues[p].shift()!;
                entry.cleanupAbort?.();
                entry.reject(this.cooldownError(remainingMs));
            }
        }
    }

    private dequeueNext(): QueueEntry<unknown> | undefined {
        for (const p of PRIORITY_ORDER) {
            while (this.queues[p].length > 0) {
                const entry = this.queues[p].shift()!;
                entry.cleanupAbort?.();
                if (entry.signal?.aborted) {
                    entry.reject(entry.signal.reason);
                    continue;
                }
                return entry;
            }
        }
        return undefined;
    }

    private hasQueuedItems(): boolean {
        return this.queues.high.length > 0 || this.queues.normal.length > 0 || this.queues.low.length > 0;
    }

    private reschedulePump(delayMs?: number) {
        if (this.drainTimer) {
            clearTimeout(this.drainTimer);
            this.drainTimer = undefined;
        }
        if (!this.hasQueuedItems()) return;
        if (delayMs === undefined) {
            this.pump();
            return;
        }
        this.drainTimer = setTimeout(() => {
            this.drainTimer = undefined;
            this.pump();
        }, Math.max(1, Math.ceil(delayMs)));
    }

    private pump() {
        if (this.drainTimer) {
            clearTimeout(this.drainTimer);
            this.drainTimer = undefined;
        }

        while (this.active < this.maxConcurrency && this.hasQueuedItems()) {
            const current = this.now();
            const cooldownRemaining = this.cooldownUntil - current;
            if (cooldownRemaining > 0) {
                this.rejectCooldownItems(cooldownRemaining);
                if (this.hasQueuedItems()) this.reschedulePump(cooldownRemaining);
                return;
            }

            if (this.minGapMs > 0 && Number.isFinite(this.lastDispatchAt)) {
                const jitter = 0.85 + this.random() * 0.3;
                const gapMs = Math.round(this.minGapMs * this.delayMultiplier * jitter);
                const gapRemaining = this.lastDispatchAt + gapMs - current;
                if (gapRemaining > 0) {
                    this.reschedulePump(gapRemaining);
                    return;
                }
            }

            const next = this.dequeueNext();
            if (!next) return;

            this.lastDispatchAt = this.now();
            this.active++;
            Promise.resolve()
                .then(() => next.fn())
                .then(next.resolve, next.reject)
                .finally(() => {
                    this.active--;
                    this.pump();
                });
        }
    }
}
