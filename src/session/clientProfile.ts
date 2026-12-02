export type FetchMode = "cors" | "navigate" | "script";
export type FetchSite = "same-origin" | "same-site" | "cross-site" | "none";

export type ClientProfile = {
    acceptLanguage: string;
    isChromium: boolean;
    chromeMajor: string;
    platform: "Windows" | "macOS" | "Linux";
    secChHeaders: () => Record<string, string>;
    fetchMetadata: (mode: FetchMode, site: FetchSite) => Record<string, string>;
};

const DEST_BY_MODE: Record<FetchMode, string> = {
    cors: "empty",
    navigate: "document",
    script: "script",
};

export function buildClientProfile(userAgent?: string, language?: string): ClientProfile {
    const lang = typeof language === "string" ? language.trim().toLowerCase() : "";
    const acceptLanguage = !lang || lang.startsWith("vi")
        ? "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7"
        : "en-US,en;q=0.9";

    const ua = userAgent ?? "";
    const isChromium = !ua || /chrome|chromium|crios|edg|opr/i.test(ua);
    const chromeMatch = ua.match(/(?:Chrome|Chromium|CriOS|Edg)\/(\d+)/i);
    const chromeMajor = chromeMatch?.[1] ?? "130";

    const platform: ClientProfile["platform"] = /Macintosh|Mac OS X/i.test(ua)
        ? "macOS"
        : /Linux/i.test(ua) && !/Android/i.test(ua)
          ? "Linux"
          : "Windows";

    return {
        acceptLanguage,
        isChromium,
        chromeMajor,
        platform,
        secChHeaders(): Record<string, string> {
            if (!isChromium) return {};
            return {
                "sec-ch-ua": `"Chromium";v="${chromeMajor}", "Google Chrome";v="${chromeMajor}", "Not?A_Brand";v="99"`,
                "sec-ch-ua-mobile": "?0",
                "sec-ch-ua-platform": `"${platform}"`,
            };
        },
        fetchMetadata(mode: FetchMode, site: FetchSite) {
            return {
                "sec-fetch-dest": DEST_BY_MODE[mode],
                "sec-fetch-mode": mode === "script" ? "no-cors" : mode,
                "sec-fetch-site": site,
            };
        },
    };
}
