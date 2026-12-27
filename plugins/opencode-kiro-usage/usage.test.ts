import assert from "node:assert/strict"
import { test } from "node:test"
import plugin from "./tui.ts"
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

test("registers /kiro-usage slash command and displays toast", async (t) => {
  t.mock.method(globalThis, "fetch", async () =>
    Response.json({
      subscriptionTitle: "KIRO FREE",
      nextDateReset: Date.UTC(2027, 0, 15) / 1000,
      usageBreakdowns: [
        {
          resourceType: "CREDIT",
          displayName: "Credits",
          currentUsage: 10,
          usageLimit: 50,
        },
      ],
    }),
  )

  const commands: any[] = []
  const toasts: any[] = []
  plugin.setup({
    options: { baseURL: "http://127.0.0.1:8001", apiKey: "k" },
    keymap: {
      registerLayer(layer: any) {
        commands.push(...layer.commands)
      },
    },
    ui: {
      toast: {
        show(toast: any) {
          toasts.push(toast)
        },
      },
    },
  })

  assert.equal(commands.length, 1)
  assert.equal(commands[0].slashName, "kiro-usage")
  assert.equal(commands[0].namespace, "palette")

  commands[0].run()
  await new Promise((resolve) => setTimeout(resolve, 10))

  assert.equal(toasts.length, 1)
  assert.equal(toasts[0].title, "Kiro Usage (KIRO FREE)")
  assert.equal(toasts[0].variant, "info")
  assert.match(toasts[0].message, /Credits: 10\/50 \(20%\)/)
})

test("shows error toast when gateway returns non-200", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response("ACP unsupported", { status: 501 }))

  let command: any
  const toasts: any[] = []
  plugin.setup({
    options: { baseURL: "http://127.0.0.1:8001", apiKey: "k" },
    keymap: {
      registerLayer(layer: any) {
        command = layer.commands[0]
      },
    },
    ui: {
      toast: {
        show(toast: any) {
          toasts.push(toast)
        },
      },
    },
  })

  command.run()
  await new Promise((resolve) => setTimeout(resolve, 10))

  assert.equal(toasts.length, 1)
  assert.equal(toasts[0].title, "Kiro Usage Error")
  assert.equal(toasts[0].variant, "error")
  assert.match(toasts[0].message, /501.*ACP unsupported/)
})
