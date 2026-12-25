import assert from "node:assert/strict"
import { test } from "node:test"
import plugin from "./index.ts"

async function provider(options: Record<string, unknown>, query?: (input: unknown, request?: unknown) => Promise<unknown>) {
  let added: any
  await plugin.setup({
    options,
    websearch: { query, transform: async (edit: any) => edit({ add: (p: any) => (added = p) }) },
  })
  return added
}

const signal = new AbortController().signal

test("sends the query to the gateway and maps the results", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async () =>
    Response.json({
      results: [
        { title: "T", url: "https://e.com", snippet: "S", publishedDate: 1787097600000 },
        { title: "U", url: "https://f.com", snippet: "R" },
      ],
    }),
  )
  const kiro = await provider({ baseURL: "http://127.0.0.1:8001/", apiKey: "k" })

  assert.equal(kiro.id, "kiro")
  assert.deepEqual(await kiro.execute({ query: "go" }, { signal }), [
    { title: "T", url: "https://e.com", content: "S", time: { published: 1787097600000 } },
    { title: "U", url: "https://f.com", content: "R", time: {} },
  ])
  const [url, init] = fetch.mock.calls[0].arguments as [string, RequestInit]
  assert.equal(url, "http://127.0.0.1:8001/v1/web_search")
  assert.equal((init.headers as Record<string, string>).Authorization, "Bearer k")
  assert.equal(init.body, JSON.stringify({ query: "go" }))
})

test("reports the gateway status and body on failure", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response("slow down", { status: 429 }))
  const kiro = await provider({ apiKey: "k" })

  await assert.rejects(kiro.execute({ query: "go" }, { signal }), /429.*slow down/)
})

test("uses the fallback provider when the gateway fails", async (t) => {
  t.mock.method(console, "warn", () => {})
  t.mock.method(globalThis, "fetch", async () => {
    throw new TypeError("fetch failed")
  })
  const results = [{ url: "https://t.com", title: "T", content: "C", time: {} }]
  const query = t.mock.fn(async (_input: unknown) => ({ data: { providerID: "tavily", results } }))
  const kiro = await provider({ apiKey: "k", fallback: "tavily" }, query)

  assert.deepEqual(await kiro.execute({ query: "go" }, { signal }), results)
  assert.deepEqual(query.mock.calls[0].arguments, [{ query: "go", providerID: "tavily" }, { signal }])
})

test("does not fall back when the search is cancelled", async (t) => {
  const cancelled = AbortSignal.abort()
  t.mock.method(globalThis, "fetch", async () => {
    throw cancelled.reason
  })
  const query = t.mock.fn(async (_input: unknown) => ({ data: { results: [] } }))
  const kiro = await provider({ apiKey: "k", fallback: "tavily" }, query)

  await assert.rejects(kiro.execute({ query: "go" }, { signal: cancelled }), /abort/i)
  assert.equal(query.mock.callCount(), 0)
})

test("uses port 8000 by default", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ results: [] }))
  await (await provider({ apiKey: "k" })).execute({ query: "go" }, { signal })

  assert.equal(fetch.mock.calls[0].arguments[0], "http://127.0.0.1:8000/v1/web_search")
})

test("gives up on a hung gateway after 20 seconds and falls back", async (t) => {
  t.mock.method(console, "warn", () => {})
  const timeout = t.mock.method(AbortSignal, "timeout", () => AbortSignal.abort(new Error("timed out")))
  t.mock.method(globalThis, "fetch", async (_url: unknown, init: RequestInit) => {
    init.signal!.throwIfAborted()
    return Response.json({ results: [] })
  })
  const query = t.mock.fn(async () => ({ data: { results: ["backup"] } }))
  const kiro = await provider({ apiKey: "k", fallback: "tavily" }, query)

  assert.deepEqual(await kiro.execute({ query: "go" }, { signal }), ["backup"])
  assert.deepEqual(timeout.mock.calls[0].arguments, [20_000])
})

test("does not fall back to itself", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response("down", { status: 502 }))
  const query = t.mock.fn(async () => ({ data: { results: [] } }))
  const kiro = await provider({ apiKey: "k", fallback: "kiro" }, query)

  await assert.rejects(kiro.execute({ query: "go" }, { signal }), /502/)
  assert.equal(query.mock.callCount(), 0)
})

test("reports a missing API key without calling the gateway", async (t) => {
  const saved = process.env.PROXY_API_KEY
  delete process.env.PROXY_API_KEY
  t.after(() => {
    if (saved !== undefined) process.env.PROXY_API_KEY = saved
  })
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ results: [] }))
  const kiro = await provider({})

  await assert.rejects(kiro.execute({ query: "go" }, { signal }), /PROXY_API_KEY/)
  assert.equal(fetch.mock.callCount(), 0)
})

test("reports both errors when the fallback also fails", async (t) => {
  t.mock.method(console, "warn", () => {})
  t.mock.method(globalThis, "fetch", async () => new Response("kiro down", { status: 502 }))
  const kiro = await provider({ apiKey: "k", fallback: "tavily" }, async () => {
    throw new Error("tavily out of credit")
  })

  await assert.rejects(kiro.execute({ query: "go" }, { signal }), /kiro down.*tavily out of credit/s)
})
