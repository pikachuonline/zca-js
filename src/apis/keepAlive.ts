import { ZaloApiError } from "../Errors/ZaloApiError.js";
import { apiFactory } from "../utils.js";

export type KeepAliveResponse = { config_vesion: number };

export const keepAliveFactory = apiFactory<KeepAliveResponse>()((api, ctx, utils) => {
    /**
     * Keep Alive?
     *
     * @throws {ZaloApiError}
     */
    return async function keepAlive() {
        const params = {
            imei: ctx.imei,
        };

        const encryptedParams = utils.encodeAES(JSON.stringify(params));
        if (!encryptedParams) throw new ZaloApiError("Failed to encrypt params");

        const response = await utils.requestWithFailover(
            api.zpwServiceMap.chat,
            (base) => utils.makeURL(`${base}/keepalive`, { params: encryptedParams }),
            {
                method: "GET",
                priority: "low",
            },
        );

        return utils.resolve(response, undefined, false);
    };
});
