import { ZaloApiError } from "../Errors/ZaloApiError.js";
import { apiFactory } from "../utils.js";

import { AvatarSize, type UnchangedProfileInfo, type User } from "../models/index.js";

export type ProfileInfo = User;

export type UserInfoResponse = {
    unchanged_profiles: Record<string, Partial<UnchangedProfileInfo>>;
    phonebook_version: number;
    changed_profiles: Record<string, ProfileInfo>;
};

export const getUserInfoFactory = apiFactory<UserInfoResponse>()((api, ctx, utils) => {
    /**
     * Get user info using user id
     *
     * @param userId User id(s)
     * @param avatarSize Avatar size (default: AvatarSize.Small)
     *
     * @throws {ZaloApiError}
     */
    return async function getUserInfo(userId: string | string[], avatarSize: AvatarSize = AvatarSize.Small) {
        if (!userId) throw new ZaloApiError("Missing user id");

        if (!Array.isArray(userId)) userId = [userId];

        userId = userId.map((id) => {
            if (id.split("_").length > 1) {
                return id;
            }
            return `${id}_0`;
        });

        const params = {
            phonebook_version: ctx.extraVer!.phonebook,
            friend_pversion_map: userId,
            avatar_size: avatarSize,
            language: ctx.language,
            show_online_status: 1,
            imei: ctx.imei,
        };

        const encryptedParams = utils.encodeAES(JSON.stringify(params));
        if (!encryptedParams) throw new ZaloApiError("Failed to encrypt params");

        const response = await utils.requestWithFailover(
            api.zpwServiceMap.profile,
            (base) => utils.makeURL(`${base}/api/social/friend/getprofiles/v2`),
            {
                method: "POST",
                body: new URLSearchParams({
                    params: encryptedParams,
                }),
                priority: "normal",
            },
        );

        return utils.resolve(response);
    };
});
