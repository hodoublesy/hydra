// The production router: a [[rules]] entry sending a place to a specialist. The Discord gateway does not go through the connector
// that applies rules elsewhere, so the router applies them: a message in that place starts the specialist, or reaches its live
// session, and never main's.
import { afterAll, afterEach, beforeAll, beforeEach, expect, spyOn, test } from 'bun:test'
import { gateway } from '../../infra/config.js'
import { registry, type SessionInfo } from '../../sessions/registry.js'
import { transport } from '../../sessions/bridge-transport.js'
import { _setRecoveryDeps, _resetRecoveryDeps, reviveDeps } from '../../app/recovery.js'
import { _resetBackoff } from '../../infra/recovery-backoff.js'
import { _setDaemonStartedAtForTesting } from '../../sessions/occupancy.js'
import { getSpecialist, setSpecialistThread } from '../../sessions/specialists.js'
import { _resetHeld, specialistThreadDeps } from '../../app/specialist-thread.js'
import { fakeAdapter } from './test-harness.js'
import { setHydra } from './test-hydra.js'

process.stderr.write = (() => true) as any

const RULE_CHAN = '400000000000000001'
const OTHER_CHAN = '400000000000000002'
const OP = '100000000000000001'
const SPEC = 'ruled'
const toml = `[specialists.${SPEC}]\nworkdir = "/tmp"\nkickoff = "be the specialist"\nhome_place = "discord:${RULE_CHAN}"\n\n[[rules]]\nplace = "discord:${RULE_CHAN}"\ntarget = "specialist:${SPEC}"\n`
const hydra = () => setHydra({ operators: [OP], channels: { [RULE_CHAN]: { requireMention: false }, [OTHER_CHAN]: { requireMention: false } }, specialists: toml })

let onMessage: (msg: any) => Promise<void>
const spies: Array<{ mockRestore(): void }> = []
const landed: Array<{ to: string; content: string }> = []
const spawns: any[][] = []
const sessions: string[] = []
const threads: string[] = []
const real = { ...specialistThreadDeps, threadExists: reviveDeps.threadExists }
let n = 0

beforeAll(async () => {
  spies.push(spyOn(gateway, 'onMessage').mockImplementation(((cb: any) => { onMessage = cb }) as any))
  spies.push(spyOn(gateway, 'send').mockImplementation((async () => ({ id: 'x' })) as any))
  spies.push(spyOn(gateway, 'typing').mockImplementation((async () => {}) as any))
  spies.push(spyOn(gateway, 'react').mockImplementation((async () => {}) as any))
  spies.push(spyOn(transport, 'sendOrQueue').mockImplementation(((to: string, m: any) => { if (m.type === 'notification') landed.push({ to, content: m.content }) }) as any))
  hydra()
  ;(await import('../../app/router.js')).bindRouter()
})
afterAll(() => { for (const s of spies) s.mockRestore() })

function occupy(threadId: string, o: { listening?: boolean } = {}): SessionInfo {
  const sessionId = `dr-sess-${++n}`
  const info = {
    sessionId, tmuxName: `dr-${n}`, topic: 't', threadId, createdAt: Date.now() - 600_000, lastActive: 1, listening: o.listening ?? false,
    engine: 'claude', sessionType: 'thread_owner', adapter: fakeAdapter({ isAlive: () => true, usage: () => null }),
  } as unknown as SessionInfo
  registry.set(sessionId, info)
  registry.setThread(threadId, sessionId)
  sessions.push(sessionId); threads.push(threadId)
  return info
}

beforeEach(() => {
  landed.length = 0; spawns.length = 0
  hydra()
  reviveDeps.threadExists = async () => true
  _setDaemonStartedAtForTesting(0)
  specialistThreadDeps.after = () => {}
  specialistThreadDeps.say = async () => {}
  const spawn = async (...args: any[]) => {
    spawns.push(args)
    const threadId = args[3]?.existingThreadId ?? `dr-new-${++n}`
    const info = occupy(threadId)
    return { name: info.tmuxName, sessionId: info.sessionId, threadId, url: '' }
  }
  _setRecoveryDeps({
    doSpawnSession: spawn as any, tryResume: async () => null,
    tryRespawn: ((threadId: string, topic: string, from: string, model: string, extra: any) => spawn(topic, undefined, undefined, { ...extra, existingThreadId: threadId, resurrectFrom: from, model })) as any,
  })
})
afterEach(() => {
  _resetRecoveryDeps(); _resetBackoff(); _resetHeld(); _setDaemonStartedAtForTesting(undefined)
  Object.assign(specialistThreadDeps, real); reviveDeps.threadExists = real.threadExists
  for (const s of sessions.splice(0)) registry.delete(s)
  for (const t of threads.splice(0)) registry.deleteThread(t)
})

/** A message in a thread under `parent`, as the gateway hands it over for a top-level message that opens a thread. */
const inThread = (threadId: string, parent: string, content = 'what repos can you see?', authorId = OP) =>
  onMessage({ id: `m${++n}`, channelId: threadId, authorId, authorUsername: 'u', content, isBot: false, isDM: false, isThread: true, parentChannelId: parent, effectiveThreadId: threadId, attachments: [], createdAt: new Date() })
const settle = async () => { for (let i = 0; i < 20; i++) await new Promise(r => setImmediate(r)) }
const toMain = () => landed.filter(l => l.to === 'main')

test('a message in a rule\'s place with no specialist running starts it in that thread; main gets nothing', async () => {
  await inThread('dr-thread-1', RULE_CHAN)
  await settle()
  expect(spawns).toHaveLength(1)
  expect(spawns[0][3]).toMatchObject({ existingThreadId: 'dr-thread-1', specialist: SPEC })
  expect(getSpecialist(SPEC)?.threadId).toBe('dr-thread-1')
  const started = registry.get(registry.getByThread('dr-thread-1')!)!
  expect(landed.map(l => l.to)).toEqual([started.sessionId])
  expect(landed[0].content).toContain('what repos can you see?')
  expect(toMain()).toHaveLength(0)
})

test('a later thread in the place goes to the specialist already running, which is not started again', async () => {
  const live = occupy('dr-thread-2', { listening: true })
  transport.bridges.set(live.sessionId, { sessionId: live.sessionId, socket: { destroyed: false, write: () => true } } as any)
  setSpecialistThread(SPEC, 'dr-thread-2')
  await inThread('dr-thread-3', RULE_CHAN, 'second')
  await settle()
  transport.bridges.delete(live.sessionId)
  expect(spawns).toHaveLength(0)
  expect(landed.map(l => l.to)).toEqual([live.sessionId])
  expect(landed[0].content).toContain('second')
  expect(toMain()).toHaveLength(0)
})

test('golden: a place no rule names is unchanged, straight to main', async () => {
  await inThread('dr-thread-4', OTHER_CHAN)
  await settle()
  expect(spawns).toHaveLength(0)
  expect(landed.map(l => l.to)).toEqual(['main'])
})

test('a direct message is never routed by a rule', async () => {
  await onMessage({ id: `m${++n}`, channelId: RULE_CHAN, authorId: OP, authorUsername: 'u', content: 'hi', isBot: false, isDM: true, isThread: false, attachments: [], createdAt: new Date() })
  await settle()
  expect(spawns).toHaveLength(0)
})
