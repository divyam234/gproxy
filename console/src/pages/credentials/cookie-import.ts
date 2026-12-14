/**
 * Cookie-Editor exports one session as many cookie rows, not many credentials.
 * An `accounts.google.com` export pasted after the AI Studio one belongs to the
 * same session and is merged into it.
 *
 * The ChatGPT import further down applies the same idea to chatgpt.com:
 * a Cookie-Editor JSON array or Header export becomes the channel's
 * `{"cookie": "name=value; …"}` secret, and several exports pasted one
 * after another become several credentials (one account each).
 */
export function parsePlaygroundCookie(input: string): Record<string, unknown> {
  const text = input.trim()
  if (!text) throw new Error("Invalid cookie data")
  if (/^[[{]/.test(text) && jsonValues(text).length > 1) {
    const sessions = parsePlaygroundCookies(text)
    if (sessions.length !== 1) throw new Error("Invalid cookie data")
    return sessions[0]
  }
  return parseOne(text)
}

function parseOne(text: string): Record<string, unknown> {
  let value: unknown = text
  if (/^[[{"]/.test(text)) {
    try { value = JSON.parse(text) }
    catch { throw new Error("Invalid cookie JSON") }
  }
  if (typeof value === "string") {
    const cookie = value.replace(/^cookie:\s*/i, "").trim()
    if (!cookie.includes("=") || /[\r\n]/.test(cookie)) throw new Error("Invalid cookie header")
    return { cookie }
  }
  if (Array.isArray(value)) {
    if (!value.length || !value.every(item => item !== null && typeof item === "object" && typeof item.name === "string" && typeof item.value === "string")) {
      throw new Error("Invalid Cookie-Editor export")
    }
    return { cookies: value }
  }
  if (value !== null && typeof value === "object" && ("cookie" in value || "cookies" in value)) {
    return value as Record<string, unknown>
  }
  throw new Error("Invalid cookie data")
}

/** The top-level JSON values written one after another, as when several exports are pasted together. */
function jsonValues(text: string): unknown[] {
  const values: unknown[] = []
  let start = -1, depth = 0, quoted = false
  for (let i = 0; i < text.length; i++) {
    const c = text[i]
    if (quoted) {
      if (c === "\\") i++
      else if (c === '"') quoted = false
    } else if (c === '"') {
      if (depth === 0) throw new Error("Invalid cookie JSON")
      quoted = true
    } else if (c === "[" || c === "{") {
      if (depth++ === 0) start = i
    } else if (c === "]" || c === "}") {
      if (--depth < 0) throw new Error("Invalid cookie JSON")
      if (depth === 0) {
        try { values.push(JSON.parse(text.slice(start, i + 1))) }
        catch { throw new Error("Invalid cookie JSON") }
      }
    } else if (depth === 0 && !/[\s,]/.test(c)) throw new Error("Invalid cookie JSON")
  }
  if (depth !== 0 || quoted) throw new Error("Invalid cookie JSON")
  return values
}

/**
 * Several sessions at once: Cookie-Editor exports pasted one after another, a
 * JSON array of exports or of `{"cookies": ...}` objects, or one Cookie header
 * per line. A single export is one session.
 */
export function parsePlaygroundCookies(input: string): Record<string, unknown>[] {
  const text = input.trim()
  if (!text) return []
  if (!/^[[{]/.test(text)) {
    return mergeAccountCookies(text.split(/\r?\n/).map(line => line.trim()).filter(line => line && !line.startsWith("#")).map(parseOne))
  }
  const sessions: unknown[] = []
  for (const value of jsonValues(text)) {
    const row = (item: unknown) => item !== null && typeof item === "object" && !Array.isArray(item) && "name" in item && "value" in item
    if (Array.isArray(value) && value.length && !value.every(row)) sessions.push(...value)
    else sessions.push(value)
  }
  return mergeAccountCookies(sessions.map(session => parseOne(typeof session === "string" ? session : JSON.stringify(session))))
}

/** The cookies that make a session; an export without any of them is not one. */
const SESSION_COOKIES = new Set(["SID", "__Secure-1PSID", "__Secure-3PSID"])

type CookieRow = Record<string, unknown> & { name: string, value: string }

function cookieRows(session: Record<string, unknown>): CookieRow[] | null {
  if (Array.isArray(session.cookies)) return session.cookies as CookieRow[]
  if (typeof session.cookie === "string") {
    return session.cookie.split(";").flatMap(pair => {
      const at = pair.indexOf("=")
      return at > 0 ? [{ name: pair.slice(0, at).trim(), value: pair.slice(at + 1).trim() }] : []
    })
  }
  return null
}

/**
 * `LSID` and its siblings are host-only cookies of `accounts.google.com`, so
 * they arrive as a separate export with no session cookies of its own. Fold
 * each such export into the session pasted before it (or after it, when it
 * comes first) instead of treating it as another account.
 */
function mergeAccountCookies(sessions: Record<string, unknown>[]): Record<string, unknown>[] {
  const accountOnly = (session: Record<string, unknown>) => {
    const rows = cookieRows(session)
    return rows !== null && rows.length > 0 && !rows.some(row => SESSION_COOKIES.has(row.name))
  }
  const merge = (session: Record<string, unknown>, extra: Record<string, unknown>) => {
    const rest = { ...session }
    delete rest.cookie
    return { ...rest, cookies: [...(cookieRows(session) ?? []), ...(cookieRows(extra) ?? [])] }
  }
  const merged: Record<string, unknown>[] = []
  let pending: Record<string, unknown>[] = []
  for (const session of sessions) {
    if (accountOnly(session)) {
      if (merged.length) merged[merged.length - 1] = merge(merged[merged.length - 1], session)
      else pending.push(session)
      continue
    }
    merged.push(pending.reduce(merge, session))
    pending = []
  }
  return pending.length ? [...merged, ...pending] : merged
}

/**
 * ChatGPT (chatgpt.com) import, mirroring the Playground one above.
 * The channel's secret is `{"cookie": "name=value; …"}` (see
 * `channels/chatgpt/auth.rs`), so Cookie-Editor rows are joined into
 * that string instead of kept as a `cookies` array, and `oai-did` is
 * lifted into `device_id`. An export without the session-token cookie
 * cannot log in and is rejected. Unlike Google, one chatgpt.com
 * export is one account: there is no cross-domain fragment to merge,
 * so each pasted export stays its own credential.
 */
const CHATGPT_SESSION_TOKEN = "__Secure-next-auth.session-token"

const isChatgptSessionCookie = (name: string) => name === CHATGPT_SESSION_TOKEN || name.startsWith(`${CHATGPT_SESSION_TOKEN}.`)

export function parseChatgptCookie(input: string): Record<string, unknown> {
  const text = input.trim()
  if (!text) throw new Error("Invalid cookie data")
  if (/^[[{]/.test(text) && jsonValues(text).length > 1) {
    const sessions = parseChatgptCookies(text)
    if (sessions.length !== 1) throw new Error("Invalid cookie data")
    return sessions[0]
  }
  return parseChatgptOne(text)
}

function parseChatgptOne(text: string): Record<string, unknown> {
  let value: unknown = text
  if (/^[[{"]/.test(text)) {
    try { value = JSON.parse(text) }
    catch { throw new Error("Invalid cookie JSON") }
  }
  if (typeof value === "string") return chatgptSecretFromCookie(value)
  if (Array.isArray(value)) return chatgptSecretFromRows(value)
  if (value !== null && typeof value === "object") {
    const object = value as Record<string, unknown>
    if (typeof object.cookie === "string") {
      const fromCookie = chatgptSecretFromCookie(object.cookie)
      return {
        ...object,
        cookie: fromCookie.cookie,
        ...(object.device_id === undefined && fromCookie.device_id !== undefined ? { device_id: fromCookie.device_id } : {}),
      }
    }
    if (Array.isArray(object.cookies)) {
      const { cookies, ...rest } = object
      return { ...chatgptSecretFromRows(cookies), ...rest }
    }
    if (typeof object.access_token === "string" && object.access_token.trim()) return object
  }
  throw new Error("Invalid cookie data")
}

function chatgptSecretFromRows(rows: unknown[]): Record<string, unknown> {
  if (!rows.length || !rows.every(item => item !== null && typeof item === "object" && typeof (item as { name?: unknown }).name === "string" && (item as { name: string }).name.trim() && typeof (item as { value?: unknown }).value === "string")) {
    throw new Error("Invalid Cookie-Editor export")
  }
  const byName = new Map<string, string>()
  for (const row of rows as { name: string, value: string }[]) byName.set(row.name.trim(), row.value)
  if (![...byName.keys()].some(isChatgptSessionCookie)) throw new Error("Invalid cookie data")
  const secret: Record<string, unknown> = { cookie: [...byName.entries()].map(([name, value]) => `${name}=${value}`).join("; ") }
  const deviceId = byName.get("oai-did")
  if (deviceId) secret.device_id = deviceId
  return secret
}

function chatgptSecretFromCookie(raw: string): Record<string, unknown> {
  const cookie = raw.replace(/^cookie:\s*/i, "").trim()
  if (!cookie || /[\r\n]/.test(cookie)) throw new Error("Invalid cookie header")
  // A bare session token stands for the session-token cookie, exactly
  // as the channel's cookie normalizer treats it.
  if (!cookie.includes("=") && !cookie.includes(";") && !/\s/.test(cookie)) return { cookie: `${CHATGPT_SESSION_TOKEN}=${cookie}` }
  const byName = new Map<string, string>()
  for (const pair of cookie.split(";")) {
    const trimmed = pair.trim()
    if (!trimmed) continue
    const at = trimmed.indexOf("=")
    if (at <= 0) throw new Error("Invalid cookie header")
    byName.set(trimmed.slice(0, at).trim(), trimmed.slice(at + 1).trim())
  }
  if (![...byName.keys()].some(isChatgptSessionCookie)) throw new Error("Invalid cookie data")
  const secret: Record<string, unknown> = { cookie: [...byName.entries()].map(([name, value]) => `${name}=${value}`).join("; ") }
  const deviceId = byName.get("oai-did")
  if (deviceId) secret.device_id = deviceId
  return secret
}

/**
 * Several ChatGPT sessions at once: Cookie-Editor exports pasted one
 * after another, a JSON array of exports, or one Cookie header per
 * line. A single export is one session (one account).
 */
export function parseChatgptCookies(input: string): Record<string, unknown>[] {
  const text = input.trim()
  if (!text) return []
  if (!/^[[{"]/.test(text)) {
    return text.split(/\r?\n/).map(line => line.trim()).filter(line => line && !line.startsWith("#")).map(parseChatgptOne)
  }
  const sessions: unknown[] = []
  for (const value of jsonValues(text)) {
    const row = (item: unknown) => item !== null && typeof item === "object" && !Array.isArray(item) && "name" in item && "value" in item
    if (Array.isArray(value) && value.length && !value.every(row)) sessions.push(...value)
    else sessions.push(value)
  }
  return sessions.map(session => parseChatgptOne(typeof session === "string" ? session : JSON.stringify(session)))
}
