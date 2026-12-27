import assert from "node:assert/strict"
import { test } from "node:test"
import { fetchUsage, formatUsageReport, parseRefreshIntervalMs } from "./usage.ts"

test("fetches usage from the gateway with bearer auth", async (t) => {
  const payload = {
    subscriptionTitle: "KIRO STUDENT",
    nextDateReset: 1798761600,
    usageBreakdowns: [
      {
        resourceType: "CREDIT",
        displayName: "Credits",
        currentUsage: 12,
        usageLimit: 500,
        currentUsageWithPrecision: 12.5,
        usageLimitWithPrecision: 500,
      },
    ],
  }
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(payload))

  const result = await fetchUsage({ baseURL: " http://127.0.0.1:8001/ ", apiKey: " k " })
  assert.deepEqual(result, payload)

  const [url, init] = fetch.mock.calls[0].arguments as [string, RequestInit]
  assert.equal(url, "http://127.0.0.1:8001/v1/usage")
  assert.equal(init.method, "GET")
  assert.equal((init.headers as Record<string, string>).Authorization, "Bearer k")
})

test("defaults blank baseURL and errors on missing or whitespace-only API key", async (t) => {
  const saved = process.env.PROXY_API_KEY
  delete process.env.PROXY_API_KEY
  t.after(() => {
    if (saved !== undefined) process.env.PROXY_API_KEY = saved
  })

  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ usageBreakdowns: [] }))
  await assert.rejects(fetchUsage({}), /PROXY_API_KEY/)
  await assert.rejects(fetchUsage({ apiKey: "   " }), /PROXY_API_KEY/)
  assert.equal(fetch.mock.callCount(), 0)

  await fetchUsage({ baseURL: "   ", apiKey: "k" })
  assert.equal(fetch.mock.calls[0].arguments[0], "http://127.0.0.1:8000/v1/usage")
})

test("reports gateway HTTP status and truncates large error bodies", async (t) => {
  const huge = `line1\n  line2   ${"x".repeat(300)}`
  t.mock.method(globalThis, "fetch", async () => new Response(huge, { status: 502 }))
  await assert.rejects(
    fetchUsage({ baseURL: "http://127.0.0.1:8001", apiKey: "k" }),
    (err: Error) => {
      assert.match(err.message, /^Kiro usage failed: 502 line1 line2 x+\.\.\.$/)
      assert.ok(err.message.length <= 185)
      return true
    },
  )
})

test("formats usage report with precision values, overages, and UTC reset date", () => {
  const report = formatUsageReport({
    subscriptionTitle: "KIRO PRO",
    nextDateReset: Date.UTC(2027, 0, 1) / 1000,
    usageBreakdowns: [
      {
        resourceType: "CREDIT",
        displayName: "Credits",
        currentUsage: 420,
        usageLimit: 500,
        currentUsageWithPrecision: 420.25,
        usageLimitWithPrecision: 500,
        currentOverages: 2.5,
      },
    ],
  })

  assert.equal(report.title, "Kiro Usage (KIRO PRO)")
  assert.equal(report.variant, "warning")
  assert.equal(report.message, "Credits: 420.25/500 (84%) +2.5 overage\nResets Jan 1 UTC")
})

test("falls back to top-level reset date when breakdown reset is non-finite", () => {
  const report = formatUsageReport({
    subscriptionTitle: "KIRO FREE",
    nextDateReset: Date.UTC(2027, 0, 15) / 1000,
    usageBreakdowns: [
      {
        resourceType: "CREDIT",
        displayName: "Credits",
        currentUsage: 10,
        usageLimit: 50,
        nextDateReset: Number.NaN,
      },
    ],
  })

  assert.equal(report.message, "Credits: 10/50 (20%)\nResets Jan 15 UTC")
})

test("handles empty breakdowns with reset date", () => {
  const report = formatUsageReport({
    subscriptionTitle: "KIRO FREE",
    nextDateReset: Date.UTC(2027, 0, 15) / 1000,
    usageBreakdowns: [],
  })

  assert.equal(report.title, "Kiro Usage (KIRO FREE)")
  assert.equal(report.variant, "info")
  assert.equal(report.message, "No usage breakdowns · resets Jan 15 UTC")
})

test("parseRefreshIntervalMs only accepts finite non-negative numbers", () => {
  assert.equal(parseRefreshIntervalMs(undefined, 60_000), 60_000)
  assert.equal(parseRefreshIntervalMs(null, 60_000), 60_000)
  assert.equal(parseRefreshIntervalMs("", 60_000), 60_000)
  assert.equal(parseRefreshIntervalMs(false, 60_000), 60_000)
  assert.equal(parseRefreshIntervalMs(-100, 60_000), 60_000)
  assert.equal(parseRefreshIntervalMs(Number.NaN, 60_000), 60_000)
  assert.equal(parseRefreshIntervalMs(Number.POSITIVE_INFINITY, 60_000), 60_000)
  assert.equal(parseRefreshIntervalMs("30000", 60_000), 60_000)
  assert.equal(parseRefreshIntervalMs(0, 60_000), 0)
  assert.equal(parseRefreshIntervalMs(30_000, 60_000), 30_000)
})
