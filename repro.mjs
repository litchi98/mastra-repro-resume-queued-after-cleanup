import { Agent } from '@mastra/core/agent'
import { createDurableAgent } from '@mastra/core/agent/durable'
import { Mastra } from '@mastra/core/mastra'
import { InMemoryStore } from '@mastra/core/storage'
import { createTool } from '@mastra/core/tools'
import { createMockModel } from '@mastra/core/test-utils/llm-mock'
import { Memory } from '@mastra/memory'
import { z } from 'zod'

const WAIT_MS = 10_000

const ask = createTool({
  id: 'ask',
  description: 'Ask the user',
  inputSchema: z.object({}),
  suspendSchema: z.object({}),
  resumeSchema: z.object({ answer: z.string() }),
  execute: async (_input, { agent }) => agent.resumeData ?? agent.suspend({}),
})

async function secondResume(cleanupAt) {
  let step = 0
  const model = createMockModel({ mockText: 'done' })
  const answerInText = model.doStream.bind(model)
  model.doStream = async (options) => {
    if (++step > 2) return answerInText(options)
    const parts = [
      { type: 'stream-start', warnings: [] },
      { type: 'tool-call', toolCallId: `call-${step}`, toolName: 'ask', input: '{}' },
      {
        type: 'finish',
        finishReason: { unified: 'tool-calls', raw: 'tool_calls' },
        usage: { inputTokens: { total: 1 }, outputTokens: { total: 1 } },
      },
    ]
    return { stream: new ReadableStream({ start(c) { for (const p of parts) c.enqueue(p); c.close() } }) }
  }

  const storage = new InMemoryStore()
  const durable = createDurableAgent({
    agent: new Agent({ id: 'a', name: 'a', instructions: 'Ask twice.', model, tools: { ask }, memory: new Memory({ storage }) }),
  })
  new Mastra({ agents: { a: durable }, storage, logger: false })

  const resumeStream = durable.resumeStream.bind(durable)
  durable.resumeStream = async (data, options) => {
    let resumed
    resumed = await resumeStream(data, {
      ...options,
      onSuspended: () => {
        if (cleanupAt === 'on-suspend') resumed.cleanup()
        if (cleanupAt === 'after-100ms') setTimeout(() => resumed.cleanup(), 100)
      },
    })
    return resumed
  }

  const target = { resourceId: 'user', threadId: 'thread' }
  const sub = await durable.subscribeToThread(target)
  const suspended = {}
  const seen = new Map()
  const suspension = (id) => (seen.has(id) ? seen.get(id) : new Promise((resolve) => (suspended[id] = resolve)))
  void (async () => {
    for await (const chunk of sub.stream) {
      if (chunk.type !== 'tool-call-suspended') continue
      const id = chunk.payload.toolCallId
      seen.set(id, chunk.runId)
      suspended[id]?.(chunk.runId)
    }
  })()

  durable.sendMessage('hi', target)
  const runId = await suspension('call-1')
  await durable.sendStreamResume({ ...target, runId, toolCallId: 'call-1', resumeData: { answer: 'one' } })
  await suspension('call-2')
  await new Promise((resolve) => setTimeout(resolve, 500))

  const second = await Promise.race([
    durable
      .sendStreamResume({ ...target, runId, toolCallId: 'call-2', resumeData: { answer: 'two' } })
      .then(() => 'resolved', (error) => `rejected: ${error.message}`),
    new Promise((resolve) => setTimeout(() => resolve(`still pending after ${WAIT_MS / 1000} s`), WAIT_MS)),
  ])
  sub.unsubscribe()
  return second
}

for (const cleanupAt of ['never', 'after-100ms', 'on-suspend'])
  console.log(`first resume cleaned up: ${cleanupAt.padEnd(11)} | second resume: ${await secondResume(cleanupAt)}`)
process.exit(0)
