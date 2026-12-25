// OpenCode web search provider backed by the gateway's POST /v1/web_search.

interface GatewayResult {
  title: string
  url: string
  snippet: string
  publishedDate?: number
}

export default {
  id: "kiro-websearch",
  async setup(ctx: any) {
    const baseURL = String(ctx.options.baseURL ?? "http://127.0.0.1:8000").replace(/\/+$/, "")
    const apiKey = ctx.options.apiKey ?? process.env.PROXY_API_KEY

    const fallback = ctx.options.fallback === "kiro" ? undefined : ctx.options.fallback

    async function search(query: string, signal: AbortSignal) {
      if (!apiKey) throw new Error("Kiro web search needs PROXY_API_KEY or the apiKey option")

      const response = await fetch(`${baseURL}/v1/web_search`, {
        method: "POST",
        headers: { "Content-Type": "application/json", Authorization: `Bearer ${apiKey}` },
        body: JSON.stringify({ query }),
        signal: AbortSignal.any([signal, AbortSignal.timeout(20_000)]),
      })
      if (!response.ok) throw new Error(`Kiro web search failed: ${response.status} ${await response.text()}`)

      const { results } = (await response.json()) as { results: GatewayResult[] }
      return results.map((r) => ({
        url: r.url,
        title: r.title,
        content: r.snippet,
        time: r.publishedDate ? { published: r.publishedDate } : {},
      }))
    }

    await ctx.websearch.transform((editor: any) => {
      editor.add({
        id: "kiro",
        name: "Kiro",
        async execute({ query }: { query: string }, { signal }: { signal: AbortSignal }) {
          try {
            return await search(query, signal)
          } catch (error) {
            if (!fallback || signal.aborted) throw error
            console.warn(`${error}. Searching with ${fallback} instead.`)
            try {
              const { data } = await ctx.websearch.query({ query, providerID: fallback }, { signal })
              return data.results
            } catch (fallbackError) {
              throw new Error(`${error}. ${fallback} also failed: ${fallbackError}`, { cause: fallbackError })
            }
          }
        },
      })
    })
  },
}
