import { describe, expect, it } from "vitest"
import { parseBulkCredentials } from "./bulk-parse"
import { parseChatgptCookie, parseChatgptCookies, parsePlaygroundCookie } from "./cookie-import"

describe("Playground cookie import", () => {
  it("imports a Cookie-Editor array as one credential, preserving HttpOnly cookies", () => {
    const cookies = [
      { name: "SAPISID", value: "fixture-signing", domain: ".google.com" },
      { name: "__Secure-1PSID", value: "fixture-session", domain: ".google.com", httpOnly: true },
    ]
    const parsed = parseBulkCredentials(JSON.stringify(cookies), "cookies")
    expect(parsed.errors).toEqual([])
    expect(parsed.items).toEqual([{ label: null, secret: { cookies }, source: 1 }])
    expect(parsePlaygroundCookie("Cookie: SID=fixture; SAPISID=fixture")).toEqual({ cookie: "SID=fixture; SAPISID=fixture" })
  })

  it("keeps the selected Google identity and rejects malformed input without echoing it", () => {
    expect(parsePlaygroundCookie('{"cookie":"SID=x; SAPISID=y","auth_user":"1"}').auth_user).toBe("1")
    expect(() => parsePlaygroundCookie('[{"secret-value"')).toThrow("Invalid cookie JSON")
    expect(parseBulkCredentials('[{"secret-value"', "cookies").errors).toEqual([{ source: 1, code: "invalidSecret" }])
  })
})

describe("ChatGPT cookie import", () => {
  const rows = [
    { name: "__Secure-next-auth.session-token.0", value: "aaa", domain: ".chatgpt.com", httpOnly: true },
    { name: "__Secure-next-auth.session-token.1", value: "bbb", domain: ".chatgpt.com", httpOnly: true },
    { name: "oai-did", value: "dev-1", domain: ".chatgpt.com" },
  ]
  const secret = {
    cookie: "__Secure-next-auth.session-token.0=aaa; __Secure-next-auth.session-token.1=bbb; oai-did=dev-1",
    device_id: "dev-1",
  }

  it("imports a Cookie-Editor array as one {cookie} credential, lifting oai-did", () => {
    expect(parseChatgptCookie(JSON.stringify(rows))).toEqual(secret)
    expect(parseChatgptCookie(JSON.stringify({ cookies: rows }))).toEqual(secret)
    const parsed = parseBulkCredentials(JSON.stringify(rows), "cookies", parseChatgptCookies)
    expect(parsed.errors).toEqual([])
    expect(parsed.items).toEqual([{ label: null, secret, source: 1 }])
  })

  it("imports a Cookie header and a bare session token", () => {
    expect(parseChatgptCookie("Cookie: __Secure-next-auth.session-token=aaa; oai-did=dev-1")).toEqual({ cookie: "__Secure-next-auth.session-token=aaa; oai-did=dev-1", device_id: "dev-1" })
    expect(parseChatgptCookie("aaa")).toEqual({ cookie: "__Secure-next-auth.session-token=aaa" })
    expect(parseChatgptCookie('{"cookie":"__Secure-next-auth.session-token=aaa","device_id":"dev-9"}')).toEqual({ cookie: "__Secure-next-auth.session-token=aaa", device_id: "dev-9" })
  })

  it("splits several pasted exports into one credential per account", () => {
    const other = [{ name: "__Secure-next-auth.session-token.0", value: "ccc", domain: ".chatgpt.com" }]
    const pasted = `${JSON.stringify(rows)}\n${JSON.stringify(other)}`
    const parsed = parseBulkCredentials(pasted, "cookies", parseChatgptCookies)
    expect(parsed.errors).toEqual([])
    expect(parsed.items.map(item => item.secret)).toEqual([secret, { cookie: "__Secure-next-auth.session-token.0=ccc" }])
    const headers = "__Secure-next-auth.session-token=aaa\n__Secure-next-auth.session-token=ccc"
    expect(parseChatgptCookies(headers).map(item => item.cookie)).toEqual(["__Secure-next-auth.session-token=aaa", "__Secure-next-auth.session-token=ccc"])
  })

  it("rejects exports without the session token and malformed JSON without echoing it", () => {
    expect(() => parseChatgptCookie("cf_clearance=xyz")).toThrow("Invalid cookie data")
    expect(() => parseChatgptCookie('[{"name":"oai-did","value":"dev-1"}]')).toThrow("Invalid cookie data")
    expect(() => parseChatgptCookie('[{"secret-value"')).toThrow("Invalid cookie JSON")
    expect(parseBulkCredentials('[{"secret-value"', "cookies", parseChatgptCookies).errors).toEqual([{ source: 1, code: "invalidSecret" }])
  })
})
