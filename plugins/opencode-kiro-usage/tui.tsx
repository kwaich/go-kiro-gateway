/** @jsxImportSource @opentui/solid */
// OpenCode TUI plugin that renders Kiro account credits in the sidebar via GET /v1/usage.

import { For, createSignal } from "solid-js"
import { fetchUsage, formatUsageReport } from "./usage.ts"

const DEFAULT_REFRESH_MS = 60_000

export default {
  id: "kiro-usage",
  setup(context: any) {
    const options = context.options ?? {}
    const parsedInterval = Number(options.refreshIntervalMs)
    const refreshIntervalMs =
      options.refreshIntervalMs !== undefined && Number.isFinite(parsedInterval) && parsedInterval >= 0
        ? parsedInterval
        : DEFAULT_REFRESH_MS

    const [heading, setHeading] = createSignal("Kiro Usage")
    const [lines, setLines] = createSignal<string[]>(["Loading..."])
    const [tone, setTone] = createSignal<"info" | "warning" | "error">("info")

    let activeController: AbortController | undefined
    let disposed = false

    async function refresh(showToast = false) {
      activeController?.abort()
      const controller = new AbortController()
      activeController = controller

      try {
        const data = await fetchUsage(options, controller.signal)
        if (disposed || controller.signal.aborted) return
        const report = formatUsageReport(data)
        setHeading(report.title)
        setLines(report.message.split("\n"))
        setTone(report.variant)
        if (showToast) {
          context.ui.toast.show({
            title: report.title,
            message: report.message,
            variant: report.variant,
            duration: 8000,
          })
        }
      } catch (error) {
        if (disposed || controller.signal.aborted) return
        const message = error instanceof Error ? error.message : String(error)
        setHeading("Kiro Usage")
        setLines([message])
        setTone("error")
        if (showToast) {
          context.ui.toast.show({
            title: "Kiro Usage Error",
            message,
            variant: "error",
            duration: 8000,
          })
        }
      } finally {
        if (activeController === controller) activeController = undefined
      }
    }

    const baseColor = () => context.theme?.text?.base
    const mutedColor = () => context.theme?.text?.muted
    const valueColor = () => {
      if (tone() === "error") return "#e06c75"
      if (tone() === "warning") return "#e5c07b"
      return mutedColor()
    }

    context.ui.slot({
      append: "sidebar.content",
      render: () => (
        <box flexDirection="column" onMouseUp={() => void refresh(false)}>
          <text fg={baseColor()}>{heading()}</text>
          <For each={lines()}>{(line) => <text fg={valueColor()}>{line}</text>}</For>
        </box>
      ),
    })

    context.keymap.layer(() => ({
      mode: "global",
      priority: 10,
      commands: [
        {
          id: "kiro.usage",
          title: "Refresh Kiro usage",
          group: "Kiro",
          palette: true,
          slash: { name: "kiro-usage" },
          run: () => {
            void refresh(true)
          },
        },
      ],
      bindings: ["kiro.usage"],
    }))

    void refresh(false)
    const timer = refreshIntervalMs > 0 ? setInterval(() => void refresh(false), refreshIntervalMs) : undefined

    return () => {
      disposed = true
      activeController?.abort()
      if (timer !== undefined) clearInterval(timer)
    }
  },
}
