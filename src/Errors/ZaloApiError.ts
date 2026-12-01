export type ZaloApiErrorDetails = {
    phase: "http" | "response" | "provider" | "transport";
    status?: number;
    /** Retry-After as supplied by the server (delta seconds or an HTTP date). */
    retryAfter?: string;
    providerCode?: number;
    cause?: unknown;
};

export class ZaloApiError extends Error {
    public code: number | null;
    public readonly phase?: ZaloApiErrorDetails["phase"];
    public readonly status?: number;
    public readonly retryAfter?: string;
    public readonly providerCode?: number;
    public readonly cause?: unknown;

    constructor(message: string, code?: number, details?: ZaloApiErrorDetails) {
        super(message);
        this.name = "ZcaApiError";
        this.code = code || null;
        if (details) {
            this.phase = details.phase;
            this.status = details.status;
            this.retryAfter = details.retryAfter;
            this.providerCode = details.providerCode;
            if ("cause" in details) {
                Object.defineProperty(this, "cause", { value: details.cause, configurable: true, writable: true });
            }
        }
    }
}
