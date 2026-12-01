import type { ContextBase } from "../context.js";
import { ZaloApiError } from "../Errors/ZaloApiError.js";
import { decryptResp, getSignKey, logger, makeURL, ParamsEncryptor, request } from "../utils.js";

function isTransportBodyError(cause: unknown): boolean {
    if (!cause || typeof cause !== "object") return false;
    const name = (cause as { name?: unknown }).name;
    return name === "AbortError" || name === "TimeoutError" || cause instanceof TypeError;
}

async function readJsonResponse(response: Response, label: string) {
    const status = response.status;
    const retryAfter = response.headers.get("retry-after") ?? undefined;
    if (!response.ok) {
        throw new ZaloApiError(`Request failed with status code ${status}`, undefined, {
            phase: "http",
            status,
            retryAfter,
        });
    }
    let text: string;
    try {
        text = await response.text();
    } catch (cause) {
        const message = cause instanceof Error && cause.message ? cause.message : `Failed to read ${label}`;
        throw new ZaloApiError(message, undefined, {
            phase: isTransportBodyError(cause) ? "transport" : "response",
            status,
            retryAfter,
            cause,
        });
    }
    try {
        return { data: JSON.parse(text), status, retryAfter };
    } catch (cause) {
        throw new ZaloApiError(`Failed to parse ${label}`, undefined, {
            phase: "response",
            status,
            retryAfter,
            cause,
        });
    }
}

export async function login(ctx: ContextBase, encryptParams: boolean) {
    const encryptedParams = await getEncryptParam(ctx, encryptParams, "getlogininfo");

    try {
        const response = await request(
            ctx,
            makeURL(ctx, "https://wpa.chat.zalo.me/api/login/getLoginInfo", {
                ...encryptedParams.params,
                nretry: 0,
            }),
        );
        const { data, status, retryAfter } = await readJsonResponse(response, "login info");
        const outerCode = data?.error_code;
        if (outerCode !== undefined && Number(outerCode) !== 0) {
            const code = Number(outerCode);
            throw new ZaloApiError(data?.error_message || "Login failed", code, {
                phase: "provider",
                status,
                retryAfter,
                providerCode: code,
            });
        }

        if (encryptedParams.enk) {
            if (typeof data?.data !== "string") {
                throw new ZaloApiError("Missing encrypted login info", undefined, {
                    phase: "response",
                    status,
                    retryAfter,
                });
            }
            const decryptedData = decryptResp(encryptedParams.enk, data.data);
            if (decryptedData == null || typeof decryptedData === "string") {
                throw new ZaloApiError("Failed to decrypt login info", undefined, {
                    phase: "response",
                    status,
                    retryAfter,
                });
            }
            const innerCode = decryptedData?.error_code;
            if (innerCode !== undefined && Number(innerCode) !== 0) {
                const code = Number(innerCode);
                const msg =
                    "error_message" in decryptedData && typeof decryptedData.error_message === "string" && decryptedData.error_message
                        ? decryptedData.error_message
                        : "Login failed";
                throw new ZaloApiError(msg, code, {
                    phase: "provider",
                    status,
                    retryAfter,
                    providerCode: code,
                });
            }
            return decryptedData;
        }

        return null;
    } catch (error) {
        logger(ctx).error("Login failed:", error);
        throw error;
    }
}

export async function getServerInfo(ctx: ContextBase, encryptParams: boolean) {
    const encryptedParams = await getEncryptParam(ctx, encryptParams, "getserverinfo");
    if (!encryptedParams.params.signkey || typeof encryptedParams.params.signkey !== "string")
        throw new ZaloApiError("Missing signkey");

    const response = await request(
        ctx,
        makeURL(
            ctx,
            "https://wpa.chat.zalo.me/api/login/getServerInfo",
            {
                imei: ctx.imei as string,
                type: ctx.API_TYPE,
                client_version: ctx.API_VERSION,
                computer_name: "Web",
                signkey: encryptedParams.params.signkey,
            },
            false,
        ),
    );
    const { data, status, retryAfter } = await readJsonResponse(response, "server info");
    const outerCode = data?.error_code;
    if (outerCode !== undefined && Number(outerCode) !== 0) {
        const code = Number(outerCode);
        throw new ZaloApiError(data?.error_message || "Failed to fetch server info", code, {
            phase: "provider",
            status,
            retryAfter,
            providerCode: code,
        });
    }

    if (data?.data == null) {
        throw new ZaloApiError("Failed to fetch server info: " + data?.error_message, undefined, {
            phase: "response",
            status,
            retryAfter,
        });
    }
    return data.data;
}

async function getEncryptParam(ctx: ContextBase, encryptParams: boolean, type: string) {
    const params = {} as Record<string, unknown>;
    const data = {
        computer_name: "Web",
        imei: ctx.imei!,
        language: ctx.language!,
        ts: Date.now(),
    };
    const encryptedData = await _encryptParam(ctx, data, encryptParams);

    if (encryptedData == null) Object.assign(params, data);
    else {
        const { encrypted_params, encrypted_data } = encryptedData;
        Object.assign(params, encrypted_params);
        params.params = encrypted_data;
    }

    params.type = ctx.API_TYPE;
    params.client_version = ctx.API_VERSION;
    params.signkey =
        type == "getserverinfo"
            ? getSignKey(type, {
                  imei: ctx.imei,
                  type: ctx.API_TYPE,
                  client_version: ctx.API_VERSION,
                  computer_name: "Web",
              })
            : getSignKey(type, params);

    return {
        params,
        enk: encryptedData ? encryptedData.enk : null,
    };
}

async function _encryptParam(ctx: ContextBase, data: Record<string, unknown>, encryptParams: boolean) {
    if (encryptParams) {
        const encryptor = new ParamsEncryptor({
            type: ctx.API_TYPE,
            imei: data.imei as string,
            firstLaunchTime: Date.now(),
        });
        try {
            const stringifiedData = JSON.stringify(data);
            const encryptedKey = encryptor.getEncryptKey();
            const encodedData = ParamsEncryptor.encodeAES(encryptedKey, stringifiedData, "base64", false);
            const params = encryptor.getParams();

            return params
                ? {
                      encrypted_data: encodedData,
                      encrypted_params: params,
                      enk: encryptedKey,
                  }
                : null;
        } catch (error) {
            throw new ZaloApiError("Failed to encrypt params: " + error);
        }
    }
    return null;
}
