// Pure helpers for fetching and formatting go-kiro-gateway's GET /v1/usage.

export interface UsageBreakdown {
  resourceType: string
  displayName?: string
  currentUsage: number
  usageLimit: number
  currentUsageWithPrecision?: number
  usageLimitWithPrecision?: number
  overageCap?: number
  currentOverages?: number
  nextDateReset?: number
  unit?: string
}

export interface UsageLimits {
  subscriptionTitle?: string
  subscriptionType?: string
  email?: string
  nextDateReset?: number
  usageBreakdowns: UsageBreakdown[]
}

export interface UsageOptions {
  baseURL?: unknown
  apiKey?: unknown
}

export async function fetchUsage(options: UsageOptions, signal?: AbortSignal): Promise<UsageLimits> {
  const baseURL = String(options.baseURL ?? "http://127.0.0.1:8000").replace(/\/+$/, "")
  const apiKey = options.apiKey ?? process.env.PROXY_API_KEY
  if (!apiKey) throw new Error("Kiro usage needs PROXY_API_KEY or the apiKey option")

  const timeout = AbortSignal.timeout(15_000)
  const combined = signal ? AbortSignal.any([signal, timeout]) : timeout

  const response = await fetch(`${baseURL}/v1/usage`, {
    method: "GET",
    headers: { Authorization: `Bearer ${apiKey}` },
    signal: combined,
  })
  if (!response.ok) {
    throw new Error(`Kiro usage failed: ${response.status} ${await response.text()}`)
  }

  return (await response.json()) as UsageLimits
}

function formatNumber(value: number): string {
  return Number.isInteger(value) ? String(value) : value.toFixed(2).replace(/\.?0+$/, "")
}

function formatResetDate(epochSeconds?: number): string | undefined {
  if (epochSeconds === undefined || !Number.isFinite(epochSeconds)) return undefined
  const date = new Date(epochSeconds * 1000)
  return date.toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" })
}

export function formatBreakdown(b: UsageBreakdown): string {
  const label = b.displayName || b.resourceType
  const used = b.currentUsageWithPrecision ?? b.currentUsage
  const limit = b.usageLimitWithPrecision ?? b.usageLimit
  const pct = limit > 0 ? Math.round((used / limit) * 100) : 0
  let line = `${label}: ${formatNumber(used)}/${formatNumber(limit)} (${pct}%)`
  if (b.currentOverages && b.currentOverages > 0) {
    line += ` +${formatNumber(b.currentOverages)} overage`
  }
  const reset = formatResetDate(b.nextDateReset)
  if (reset) {
    line += ` · resets ${reset}`
  }
  return line
}

export function formatUsageReport(data: UsageLimits): { title: string; message: string; variant: "info" | "warning" } {
  const plan = data.subscriptionTitle || data.subscriptionType || "Kiro"
  const title = `Kiro Usage (${plan})`

  if (!data.usageBreakdowns || data.usageBreakdowns.length === 0) {
    const reset = formatResetDate(data.nextDateReset)
    return {
      title,
      message: reset ? `No usage breakdowns · resets ${reset}` : "No usage breakdowns",
      variant: "info",
    }
  }

  let hasHighUsage = false
  const lines = data.usageBreakdowns.map((b) => {
    const used = b.currentUsageWithPrecision ?? b.currentUsage
    const limit = b.usageLimitWithPrecision ?? b.usageLimit
    if (limit > 0 && used / limit >= 0.8) hasHighUsage = true
    return formatBreakdown(b)
  })

  const anyBreakdownHasReset = data.usageBreakdowns.some((b) => b.nextDateReset !== undefined)
  if (!anyBreakdownHasReset) {
    const reset = formatResetDate(data.nextDateReset)
    if (reset) lines.push(`Resets ${reset}`)
  }

  return {
    title,
    message: lines.join("\n"),
    variant: hasHighUsage ? "warning" : "info",
  }
}
