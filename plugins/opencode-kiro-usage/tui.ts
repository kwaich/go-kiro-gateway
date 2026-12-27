// OpenCode TUI plugin that shows Kiro account credits via GET /v1/usage (zero LLM credits).

import { fetchUsage, formatUsageReport } from "./usage.ts"

export default {
  id: "kiro-usage",
  setup(context: any) {
    const options = context.options ?? {}
    let activeController: AbortController | undefined

    async function showUsage() {
      activeController?.abort()
      const controller = new AbortController()
      activeController = controller

      try {
        const data = await fetchUsage(options, controller.signal)
        if (controller.signal.aborted) return
        const report = formatUsageReport(data)
        context.ui.toast.show({
          title: report.title,
          message: report.message,
          variant: report.variant,
          duration: 8000,
        })
      } catch (error) {
        if (controller.signal.aborted) return
        context.ui.toast.show({
          title: "Kiro Usage Error",
          message: error instanceof Error ? error.message : String(error),
          variant: "error",
          duration: 8000,
        })
      } finally {
        if (activeController === controller) activeController = undefined
      }
    }

    context.keymap.registerLayer({
      commands: [
        {
          namespace: "palette",
          category: "Kiro",
          name: "kiro.usage",
          title: "Show Kiro usage",
          desc: "Check remaining Kiro credits via /v1/usage (zero LLM credits)",
          slashName: "kiro-usage",
          run: () => {
            void showUsage()
          },
        },
      ],
    })
  },
}
