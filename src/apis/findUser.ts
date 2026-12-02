import { ZaloApiError } from "../Errors/ZaloApiError.js";
import { apiFactory } from "../utils.js";

import { AvatarSize, type UserBasic } from "../models/index.js";

export type FindUserResponse = UserBasic;

export const findUserFactory = apiFactory<FindUserResponse>()((api, ctx, utils) => {
    /**
     * Find user by phone number
     *
     * @param phoneNumber Phone number
     * @param avatarSize Avatar size (default: AvatarSize.Large)
     *
     * @throws {ZaloApiError}
     */
    return async function findUser(phoneNumber: string, avatarSize: AvatarSize = AvatarSize.Large) {
        if (!phoneNumber) throw new ZaloApiError("Missing phoneNumber");
        if (phoneNumber.startsWith("0")) {
            if (ctx.language == "vi") phoneNumber = "84" + phoneNumber.slice(1);
        }

        const params = {
            phone: phoneNumber,
            avatar_size: avatarSize,
            language: ctx.language,
            imei: ctx.imei,
            reqSrc: 40,
        };

        const encryptedParams = utils.encodeAES(JSON.stringify(params));
        if (!encryptedParams) throw new ZaloApiError("Failed to encrypt message");

        const response = await utils.requestWithFailover(
            api.zpwServiceMap.friend,
            (base) => utils.makeURL(`${base}/api/friend/profile/get`, { params: encryptedParams }),
            { priority: "normal" },
        );

        return utils.resolve(response);
    };
});
