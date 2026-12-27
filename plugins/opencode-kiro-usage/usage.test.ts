import assert from "node:assert/strict"
import { test } from "node:test"
import { fetchUsage, formatUsageReport } from "./usage.ts"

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

  const result = await fetchUsage({ baseURL: "http://127.0.0.1:8001/", apiKey: "k" })
  assert.deepEqual(result, payload)

  const [url, init] = fetch.mock.calls[0].arguments as [string, RequestInit]
  assert.equal(url, "http://127.0.0.1:8001/v1/usage")
  assert.equal(init.method, "GET")
  assert.equal((init.headers as Record<string, string>).Authorization, "Bearer k")
})

test("uses port 8000 by default and errors on missing API key", async (t) => {
  const saved = process.env.PROXY_API_KEY
  delete process.env.PROXY_API_KEY
  t.after(() => {
    if (saved !== undefined) process.env.PROXY_API_KEY = saved
  })

  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ usageBreakdowns: [] }))
  await assert.rejects(fetchUsage({}), /PROXY_API_KEY/)
  assert.equal(fetch.mock.callCount(), 0)

  await fetchUsage({ apiKey: "k" })
  assert.equal(fetch.mock.calls[0].arguments[0], "http://127.0.0.1:8000/v1/usage")
})

test("reports gateway HTTP status and body on failure", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response("ACP unsupported", { status: 501 }))
  await assert.rejects(fetchUsage({ baseURL: "http://127.0.0.1:8001", apiKey: "k" }), /501.*ACP unsupported/)
})

test("formats usage report with precision values, overages, and reset date", () => {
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
  assert.equal(report.message, "Credits: 420.25/500 (84%) +2.5 overage\nResets Jan 1")
})

test("handles empty breakdowns with reset date", () => {
  const report = formatUsageReport({
    subscriptionTitle: "KIRO FREE",
    nextDateReset: Date.UTC(2027, 0, 15) / 1000,
    usageBreakdowns: [],
  })

  assert.equal(report.title, "Kiro Usage (KIRO FREE)")
  assert.equal(report.variant, "info")
  assert.equal(report.message, "No usage breakdowns · resets Jan 15")
})
