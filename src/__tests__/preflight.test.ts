/**
 * `preflightEnqueue` / `toEnqueueError`: the client-side half of an enqueue as a pure export. The order,
 * limit-resolution and call-level cases pin its behaviour; the equivalence suite (mock Redis) pins the
 * promise that it IS what `enqueue` / `enqueueMany` run before Redis — not a copy that can drift.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { RedisJMEnqueueError } from '../errors'
import { preflightEnqueue, toEnqueueError } from '../index'
import { Job } from '../job'
import { MAINTENANCE_JOB_NAME, MAINTENANCE_LANE } from '../maintenance'
import { RedisJM } from '../redisjm'
import type { EnqueueFailedEventPayload, EnqueueOptions, EnqueueRefusal, JobMetadata, RedisJMOptions } from '../types'
import { createMockRedis } from './mock-redis'
import { mockHelpers } from './unit-helpers'

type Entry = { runId: any; inputs: any }

const job = (metadata: Partial<JobMetadata> = {}): Job<any> => new Job<any>({ jobName: 'j', ...metadata }, vi.fn())

/** What a call threw (fails the test when it didn't throw). */
function thrown(fn: () => unknown): Error {
  try {
    fn()
  } catch (err) {
    return err as Error
  }
  throw new Error('expected a throw')
}


describe('preflightEnqueue', () => {
  // ---------------------------------------------------------------------------------------------
  describe('per-entry check order', () => {
    // One entry breaking every check, then one check fixed per row. Unserializable inputs are also the
    // "large" ones (the pad) and carry the veto, so each row only differs from the previous by one fix.
    const big = 'x'.repeat(50)
    const rows: Array<[string, Entry, EnqueueRefusal['status'] | undefined]> = [
      ['breaks all four', { runId: 'toolong', inputs: { veto: true, pad: big, n: 1n } }, 'run-id-too-large'],
      ['runId fixed', { runId: 'ok', inputs: { veto: true, pad: big, n: 1n } }, 'inputs-unserializable'],
      ['serializable', { runId: 'ok', inputs: { veto: true, pad: big } }, 'inputs-too-large'],
      ['small enough', { runId: 'ok', inputs: { veto: true } }, 'invalid'],
      ['valid', { runId: 'ok', inputs: {} }, undefined],
    ]
    const validate = ({ inputs }: { inputs: { veto?: boolean } }) => (inputs.veto ? 'vetoed' : undefined)
    const limits = { maxRunIdBytes: 4, maxInputsBytes: 20 }

    it.each(rows)('%s → %s', (_name, entry, status) => {
      expect(preflightEnqueue(job({ validate }), [entry], undefined, limits)[0]?.status).toBe(status)
    })

    it('reports each refusal with its fields, densely, in entry order', () => {
      const result = preflightEnqueue(job({ validate }), rows.map(([, entry]) => entry), undefined, limits)
      expect(result).toHaveLength(rows.length)
      expect(Object.keys(result)).toEqual(['0', '1', '2', '3', '4']) // no holes: `forEach` / `map` see every entry
      expect(result[0]).toEqual({ status: 'run-id-too-large', jobId: 'j#toolong', size: 7, limit: 4 })
      expect(result[1]).toMatchObject({ status: 'inputs-unserializable', jobId: 'j#ok' })
      expect((result[1] as { error: Error }).error).toBeInstanceOf(TypeError) // the BigInt
      expect(result[2]).toEqual({
        status: 'inputs-too-large',
        jobId: 'j#ok',
        size: Buffer.byteLength(JSON.stringify({ veto: true, pad: big })),
        limit: 20,
      })
      expect(result[3]).toEqual({ status: 'invalid', jobId: 'j#ok', reason: 'vetoed' })
      expect(result[4]).toBeUndefined()
    })

    // WHY: the order is about which checks RUN, not only which result wins — the runId is checked before
    // the inputs are serialized, and `validate` only sees entries every built-in check accepted.
    it('a refused entry runs none of the later checks', () => {
      const toJSON = vi.fn(() => ({}))
      const spy = vi.fn(validate)
      preflightEnqueue(job({ validate: spy }), [{ runId: 'toolong', inputs: { toJSON } }], undefined, limits)
      expect(toJSON).not.toHaveBeenCalled()
      preflightEnqueue(job({ validate: spy }), rows.map(([, entry]) => entry), undefined, limits)
      expect(spy.mock.calls.map(([e]) => e)).toEqual([
        { runId: 'ok', inputs: { veto: true } },
        { runId: 'ok', inputs: {} },
      ])
    })

    it('a throwing toJSON is inputs-unserializable with that error; only a non-empty string from validate refuses', () => {
      const boom = new Error('boom')
      const [refusal] = preflightEnqueue(job(), [{ runId: 'a', inputs: { toJSON: () => { throw boom } } }])
      expect(refusal).toEqual({ status: 'inputs-unserializable', jobId: 'j#a', error: boom })
      expect((refusal as { error: Error }).error).toBe(boom)
      const echo = job({ validate: ({ inputs }) => inputs })
      expect(preflightEnqueue(echo, ['', undefined, false, 0, 'nope'].map((inputs, i) => ({ runId: `r${i}`, inputs }))))
        .toEqual([undefined, undefined, undefined, undefined, { status: 'invalid', jobId: 'j#r4', reason: 'nope' }])
    })
  })

  // ---------------------------------------------------------------------------------------------
  describe('limits', () => {
    // [manager value, job value, effective limit (0 = off)] — the job's value wins, also when looser; 0 disables.
    const cases: Array<[number | undefined, number | undefined, number]> = [
      [10, undefined, 10],
      [10, 3, 3],
      [10, 100, 100],
      [10, 0, 0],
      [0, undefined, 0],
      [0, 3, 3],
      [10, -5, 0],
      [10, Number.NaN, 0],
    ]

    it.each(cases)('maxRunIdBytes: manager %s, job %s → %s', (managerValue, jobValue, limit) => {
      const [refusal] = preflightEnqueue(job({ maxRunIdBytes: jobValue }), [{ runId: 'r'.repeat(200), inputs: null }], undefined, { maxRunIdBytes: managerValue })
      expect(refusal).toEqual(limit ? { status: 'run-id-too-large', jobId: `j#${'r'.repeat(200)}`, size: 200, limit } : undefined)
    })

    it.each(cases)('maxInputsBytes: manager %s, job %s → %s', (managerValue, jobValue, limit) => {
      const inputs = 'p'.repeat(198) // 200 bytes serialized (the quotes)
      const [refusal] = preflightEnqueue(job({ maxInputsBytes: jobValue }), [{ runId: 'r', inputs }], undefined, { maxInputsBytes: managerValue })
      expect(refusal).toEqual(limit ? { status: 'inputs-too-large', jobId: 'j#r', size: 200, limit } : undefined)
    })

    it('undefined inputs serialize to nothing: 0 bytes, never too large', () => {
      expect(preflightEnqueue(job({ maxInputsBytes: 1 }), [{ runId: 'r', inputs: undefined }])).toEqual([undefined])
    })
  })

  // ---------------------------------------------------------------------------------------------
  describe('where the manager-level limits come from', () => {
    const options: RedisJMOptions = { maxInputsBytes: 50, resourceCaps: { w: 1 }, logger: false }
    const big = { runId: 'r', inputs: 'x'.repeat(60) } // 62 bytes serialized
    const tooLarge = { status: 'inputs-too-large', jobId: 'b#r', size: 62, limit: 50 }

    // WHY: the standard setup — a job from `createJob` — must preflight against the limits its own
    // `job.enqueue()` applies, without the caller repeating them.
    it('omitted: the manager a createJob job is bound to, as job.enqueue() uses', async () => {
      const m = new RedisJM(createMockRedis(), 'g', options)
      const bound = m.createJob({ jobName: 'b', resources: ['w'] }, vi.fn())
      const [refusal] = preflightEnqueue(bound, [big])
      expect(refusal).toEqual(tooLarge)
      await expect(bound.enqueue(big.runId, big.inputs)).rejects.toEqual(toEnqueueError(refusal!))
      expect(preflightEnqueue(bound, [{ runId: 'ok', inputs: null }])).toEqual([undefined]) // `w` is capped there
      expect(await bound.enqueue('ok', null)).toMatchObject({ status: 'queued' })
    })

    it('omitted: the Job constructor\'s manager, or the one set with setDefaultManager', () => {
      const m = new RedisJM(createMockRedis(), 'g', options)
      const viaConstructor = new Job({ jobName: 'b' }, vi.fn(), m)
      const viaSetter = new Job({ jobName: 'b' }, vi.fn())
      viaSetter.setDefaultManager(m)
      expect(preflightEnqueue(viaConstructor, [big])).toEqual([tooLarge])
      expect(preflightEnqueue(viaSetter, [big])).toEqual([tooLarge])
    })

    it('an explicit manager argument wins over the bound manager', () => {
      const bound = new Job({ jobName: 'b', resources: ['w'] }, vi.fn(), new RedisJM(createMockRedis(), 'g', options))
      expect(preflightEnqueue(bound, [big], undefined, { maxInputsBytes: 100, resourceCaps: { w: 1 } })).toEqual([undefined])
      const other = new RedisJM(createMockRedis(), 'g', { maxInputsBytes: 10, resourceCaps: { w: 1 } })
      expect(preflightEnqueue(bound, [big], undefined, other)).toEqual([{ ...tooLarge, limit: 10 }])
      // `{}` is an explicit argument too: the library defaults, where `w` has no cap.
      expect(() => preflightEnqueue(bound, [big], undefined, {})).toThrow(/declares resource "w"/)
    })

    it('a RedisJM instance, its getOptions() and its raw options give the same result', () => {
      const raw: RedisJMOptions = { maxRunIdBytes: 5, maxInputsBytes: 20, resourceCaps: { w: 2.7 } }
      const m = new RedisJM(createMockRedis(), 'g', raw)
      const writer = job({ resources: ['w'] })
      const entries = [{ runId: 'abcdef', inputs: null }, { runId: 'a', inputs: 'x'.repeat(30) }, { runId: 'b', inputs: null }]
      const result = preflightEnqueue(writer, entries, undefined, m)
      expect(result).toEqual([
        { status: 'run-id-too-large', jobId: 'j#abcdef', size: 6, limit: 5 },
        { status: 'inputs-too-large', jobId: 'j#a', size: 32, limit: 20 },
        undefined,
      ])
      expect(preflightEnqueue(writer, entries, undefined, m.getOptions())).toEqual(result)
      expect(preflightEnqueue(writer, entries, undefined, raw)).toEqual(result)
      expect(() => preflightEnqueue(writer, entries, undefined, { resourceCaps: { w: -1 } })).toThrow(TypeError)
    })

    it('no manager anywhere: the library defaults (maxRunIdBytes 1024, maxInputsBytes off, no resource caps)', () => {
      expect(preflightEnqueue(job(), [
        { runId: 'x'.repeat(1024), inputs: 'p'.repeat(100_000) },
        { runId: 'x'.repeat(1025), inputs: null },
      ])).toEqual([undefined, { status: 'run-id-too-large', jobId: `j#${'x'.repeat(1025)}`, size: 1025, limit: 1024 }])
      expect(() => preflightEnqueue(job({ resources: ['w'] }), [big])).toThrow(/declares resource "w"/)
    })
  })

  // ---------------------------------------------------------------------------------------------
  describe('runId sizing', () => {
    // WHY: JS callers pass numeric ids; they are stored (and measured) in their string form.
    it('measures a numeric runId by its string form', () => {
      const tight = job({ maxRunIdBytes: 3 })
      expect(preflightEnqueue(tight, [{ runId: 123 as any, inputs: null }, { runId: 1234 as any, inputs: null }]))
        .toEqual([undefined, { status: 'run-id-too-large', jobId: 'j#1234', size: 4, limit: 3 }])
    })

    it.each([
      ['é'.repeat(2), 4], // 2 bytes per char
      ['€', 3], // 3 bytes, one UTF-16 unit
      ['😀', 4], // 4 bytes, two UTF-16 units
      ['aé€😀', 10],
    ])('measures %j in UTF-8 bytes (%i)', (runId, bytes) => {
      expect(preflightEnqueue(job({ maxRunIdBytes: bytes }), [{ runId, inputs: null }])).toEqual([undefined])
      expect(preflightEnqueue(job({ maxRunIdBytes: bytes - 1 }), [{ runId, inputs: null }]))
        .toEqual([{ status: 'run-id-too-large', jobId: `j#${runId}`, size: bytes, limit: bytes - 1 }])
    })

    it('excludes a multi-byte job name from the runId size', () => {
      const named = new Job({ jobName: 'jöb', maxRunIdBytes: 4 }, vi.fn())
      expect(preflightEnqueue(named, [{ runId: 'abcd', inputs: null }, { runId: 'abcde', inputs: null }]))
        .toEqual([undefined, { status: 'run-id-too-large', jobId: 'jöb#abcde', size: 5, limit: 4 }])
    })
  })

  // ---------------------------------------------------------------------------------------------
  describe('call-level throws', () => {
    const entries = [{ runId: 'r', inputs: null }]

    it('a bad lane throws a plain Error (the maintenance job is exempt)', () => {
      const err = thrown(() => preflightEnqueue(job({ lane: 'a:b' }), entries))
      expect(err).not.toBeInstanceOf(TypeError)
      expect(err.message).toMatch(/Lane "a:b" is invalid/)
      expect(() => preflightEnqueue(job({ lane: '__x' }), entries)).toThrow(/Lane "__x" is invalid/)
      const maintenance = new Job({ jobName: MAINTENANCE_JOB_NAME, lane: MAINTENANCE_LANE }, vi.fn())
      expect(preflightEnqueue(maintenance, entries)).toEqual([undefined])
    })

    it('a bad delay, or first + delay > 0, throws a TypeError', () => {
      for (const delay of [Number.NaN, -1, Number.POSITIVE_INFINITY]) {
        expect(() => preflightEnqueue(job(), entries, { delay })).toThrow(/delay must be a finite number >= 0/)
      }
      const firstDelayed = thrown(() => preflightEnqueue(job(), entries, { first: true, delay: 5 }))
      expect(firstDelayed).toBeInstanceOf(TypeError)
      expect(firstDelayed.message).toMatch(/cannot be combined with a delay/)
      expect(preflightEnqueue(job(), entries, { first: true, delay: 0 })).toEqual([undefined])
      expect(preflightEnqueue(job(), entries, { delay: 5 })).toEqual([undefined])
    })

    it('a bad or uncapped resource throws (TypeError / Error)', () => {
      const caps = { resourceCaps: { writes: 1 } }
      const uncapped = thrown(() => preflightEnqueue(job({ resources: ['nope'] }), entries, undefined, caps))
      expect(uncapped).not.toBeInstanceOf(TypeError)
      expect(uncapped.message).toMatch(/declares resource "nope"/)
      expect(() => preflightEnqueue(job({ resources: ['job'] }), entries, undefined, caps)).toThrow(TypeError)
      expect(() => preflightEnqueue(job({ resources: 'writes' as any }), entries, undefined, caps)).toThrow(/must be an array of names/)
      expect(preflightEnqueue(job({ resources: ['writes', 'writes'] }), entries, undefined, caps)).toEqual([undefined])
    })

    it('a throwing validate propagates as is', () => {
      const bug = new Error('bug')
      const err = thrown(() => preflightEnqueue(job({ validate: () => { throw bug } }), entries))
      expect(err).toBe(bug)
    })

    it('call-level checks come first, in order: lane, delay, resources — before any entry is judged', () => {
      const validate = vi.fn(() => 'never')
      expect(() => preflightEnqueue(job({ lane: 'a:b', resources: ['nope'] }), entries, { delay: -1 })).toThrow(/Lane/)
      expect(() => preflightEnqueue(job({ resources: ['nope'] }), entries, { delay: -1 })).toThrow(/delay/)
      expect(() => preflightEnqueue(job({ resources: ['nope'], validate }), [{ runId: 'x'.repeat(2000), inputs: 1n }]))
        .toThrow(/declares resource "nope"/)
      expect(validate).not.toHaveBeenCalled()
    })

    it('an empty batch returns [] without validating resources (lane and delay are still checked)', () => {
      expect(preflightEnqueue(job({ resources: ['nope'] }), [])).toEqual([])
      expect(() => preflightEnqueue(job({ lane: 'a:b' }), [])).toThrow(/Lane/)
      expect(() => preflightEnqueue(job(), [], { delay: -1 })).toThrow(TypeError)
    })
  })
})

// -------------------------------------------------------------------------------------------------
describe('toEnqueueError', () => {
  it('builds the RedisJMEnqueueError a single enqueue throws, per refusal kind', () => {
    const tooLongId = toEnqueueError({ status: 'run-id-too-large', jobId: 'j#abc', size: 3, limit: 2 })
    expect(tooLongId).toBeInstanceOf(RedisJMEnqueueError)
    expect(tooLongId).toMatchObject({
      name: 'RedisJMEnqueueError',
      reason: 'run-id-too-large',
      jobId: 'j#abc',
      message: 'enqueue of "j#abc" failed (run-id-too-large): runId is 3 bytes, limit is 2',
      cause: { message: 'runId is 3 bytes, limit is 2' },
    })
    expect(tooLongId.detail).toBeUndefined()
    expect(toEnqueueError({ status: 'inputs-too-large', jobId: 'j#a', size: 30, limit: 20 }).message)
      .toBe('enqueue of "j#a" failed (inputs-too-large): serialized inputs are 30 bytes, limit is 20')
    const stringifyError = new TypeError('Do not know how to serialize a BigInt')
    const unserializable = toEnqueueError({ status: 'inputs-unserializable', jobId: 'j#a', error: stringifyError })
    expect(unserializable.cause).toBe(stringifyError)
    expect(unserializable.message).toBe('enqueue of "j#a" failed (inputs-unserializable): Do not know how to serialize a BigInt')
    const invalid = toEnqueueError({ status: 'invalid', jobId: 'j#a', reason: 'too-many-ids' })
    expect([invalid.reason, invalid.detail, invalid.cause.message]).toEqual(['invalid', 'too-many-ids', 'rejected by validate: too-many-ids'])
  })

  it('throws a TypeError for anything that is not a pre-Redis refusal', () => {
    expect(() => toEnqueueError({ status: 'busy', jobId: 'j#a', limitedBy: 'job' } as any)).toThrow(TypeError)
    expect(() => toEnqueueError({ status: 'queued', jobId: 'j#a' } as any)).toThrow(/status "queued" is not a pre-Redis refusal/)
  })
})

// -------------------------------------------------------------------------------------------------
/**
 * The stability promise: `preflightEnqueue` is the code `enqueue` / `enqueueMany` run before Redis. Checked
 * against the real calls on mock Redis over generated batches; the first batch has one entry per subset of
 * the four per-entry checks it breaks, so a copy that ran any two checks in another order would disagree
 * with the real call on the entry breaking exactly those two.
 */
describe('equivalence with enqueue / enqueueMany', () => {
  let redis: ReturnType<typeof createMockRedis>
  beforeEach(() => {
    redis = createMockRedis()
  })
  const { newManager, readRecord } = mockHelpers(() => redis)

  /** Deterministic PRNG (mulberry32), so a failure reproduces. */
  function prng(seed: number): () => number {
    let s = seed
    return () => {
      s = (s + 0x6d2b79f5) | 0
      let t = Math.imul(s ^ (s >>> 15), 1 | s)
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296
    }
  }

  interface Breaks { runId: boolean; unserializable: boolean; large: boolean; veto: boolean }
  interface Batch { manager: RedisJMOptions; jobMeta: Partial<JobMetadata>; options?: EnqueueOptions; entries: Entry[] }

  // Long runIds are 16-40 bytes (over 8 / 12), short ones at most 4; large inputs are over 200 bytes
  // (over 64 / 100), small ones about 20.
  const longRunIds = ['x'.repeat(40), 'é'.repeat(20), '😀'.repeat(10), 1234567890123456]
  const shortRunIds = (k: number) => [`r${k}`, 'é', '😀', k]
  const unserializable = [
    (o: Record<string, unknown>) => ({ ...o, n: 1n }),
    (o: Record<string, unknown>) => { const c: Record<string, unknown> = { ...o }; c.self = c; return c },
    (o: Record<string, unknown>) => ({ ...o, toJSON: () => { throw new Error('toJSON failed') } }),
  ]
  // Pure (it runs once per call: preflight, enqueueMany, enqueue): refuses a veto; '' and non-strings accept.
  const validate = ({ runId, inputs }: { runId: string; inputs: any }): any =>
    inputs?.veto ? 'vetoed' : inputs?.soft ? '' : inputs?.weird ? 42 : String(runId).startsWith('v-') ? 'bad-id' : undefined

  const pick = <T>(rnd: () => number, list: T[]): T => list[Math.floor(rnd() * list.length)]

  function makeEntry(b: Breaks, k: number, rnd: () => number): Entry {
    const runId = b.runId ? pick(rnd, longRunIds) : pick(rnd, [...shortRunIds(k), `v-${k}`])
    if (!b.unserializable && !b.large && !b.veto && rnd() < 0.15) return { runId, inputs: undefined }
    let inputs: Record<string, unknown> = { k, ...pick(rnd, [{}, { soft: true }, { weird: true }]) }
    if (b.large) inputs.pad = 'p'.repeat(200)
    if (b.veto) inputs.veto = true
    if (b.unserializable) inputs = pick(rnd, unserializable)(inputs)
    return { runId, inputs }
  }

  function batches(): Batch[] {
    const rnd = prng(0x5eed)
    const all: Batch[] = []
    // Every subset of the four checks, each with all limits on — `runId` stays short unless it is a break.
    const subsets: Breaks[] = []
    for (let mask = 0; mask < 16; mask++) {
      subsets.push({ runId: !!(mask & 1), unserializable: !!(mask & 2), large: !!(mask & 4), veto: !!(mask & 8) })
    }
    all.push({
      manager: { maxRunIdBytes: 8, maxInputsBytes: 64 },
      jobMeta: {},
      entries: subsets.map((b, k) => ({ ...makeEntry(b, k, rnd), ...(b.runId ? {} : { runId: `r${k}` }) })),
    })
    const managers: RedisJMOptions[] = [
      {},
      { maxRunIdBytes: 8, maxInputsBytes: 64 },
      { maxRunIdBytes: 0, maxInputsBytes: 64, resourceCaps: { api: 1000, writes: 2 } },
      { maxRunIdBytes: 8, resourceCaps: { writes: 1 } },
    ]
    const jobLimits: Array<Partial<JobMetadata>> = [{}, { maxRunIdBytes: 12 }, { maxInputsBytes: 100 }, { maxRunIdBytes: 0, maxInputsBytes: 0 }]
    const options: Array<EnqueueOptions | undefined> = [undefined, { first: true }, { delay: 1000 }, { first: true, delay: 0 }]
    for (let n = 0; n < 60; n++) {
      const entries: Entry[] = []
      const size = 1 + Math.floor(rnd() * 8)
      for (let k = 0; k < size; k++) {
        const b = { runId: rnd() < 0.4, unserializable: rnd() < 0.3, large: rnd() < 0.4, veto: rnd() < 0.3 }
        const entry = makeEntry(b, k, rnd)
        // A repeated runId: in-batch dedupe (in Redis) must not change which entries are refused here.
        if (k > 0 && rnd() < 0.2) entry.runId = entries[0].runId
        entries.push(entry)
      }
      // Most jobs on a manager with resource caps declare (capped) resources: busy outcomes come from Redis.
      const manager = pick(rnd, managers)
      const caps = Object.keys(manager.resourceCaps ?? {})
      const jobMeta = { ...pick(rnd, jobLimits), ...(caps.length && rnd() < 0.7 ? { resources: caps } : {}) }
      all.push({ manager, jobMeta, options: pick(rnd, options), entries })
    }
    return all
  }

  it('preflightEnqueue equals the refused slots of enqueueMany, and every single-run call throws toEnqueueError(refusal)', async () => {
    const seen = new Set<string>()
    for (const [n, batch] of batches().entries()) {
      redis = createMockRedis()
      const m = newManager(batch.manager)
      const failed: EnqueueFailedEventPayload[] = []
      m.hook('enqueueFailed', (p) => { failed.push(p) })
      // Bound to `m`, as `createJob` does: the preflight without a manager argument must use `m` too.
      const subject = new Job<any>({ jobName: 'eq', validate, ...batch.jobMeta }, vi.fn(), m)
      // Rotate the explicit manager argument: the manager itself, its resolved options, the raw options.
      const explicit = [m, m.getOptions(), batch.manager][n % 3]
      const preflight = preflightEnqueue(subject, batch.entries, batch.options, explicit)
      expect(preflightEnqueue(subject, batch.entries, batch.options), `batch ${n}`).toEqual(preflight)
      const many = await m.enqueueMany(subject, batch.entries, batch.options)
      expect(preflight).toHaveLength(batch.entries.length)
      for (const [i, refusal] of preflight.entries()) {
        seen.add(many[i].status)
        if (refusal) {
          expect(many[i], `batch ${n} entry ${i}`).toEqual(refusal)
        } else {
          expect(['queued', 'deduped', 'busy', 'full'], `batch ${n} entry ${i}`).toContain(many[i].status)
        }
      }
      if (n === 0) {
        // The documented order, entry by entry (mask bit 0 = runId, 1 = unserializable, 2 = large, 3 = veto).
        const first = (mask: number) => (mask & 1 ? 'run-id-too-large' : mask & 2 ? 'inputs-unserializable' : mask & 4 ? 'inputs-too-large' : mask & 8 ? 'invalid' : 'queued')
        expect(many.map((r) => r.status)).toEqual(Array.from({ length: 16 }, (_, mask) => first(mask)))
      }
      const delay = batch.options?.delay
      for (const [i, { runId, inputs }] of batch.entries.entries()) {
        const refusal = preflight[i]
        // (A delayed `queueFirst` is a call-level throw: covered by the next test.)
        const calls: Array<[string, () => Promise<unknown>]> = [
          ['enqueue', () => m.enqueue(subject, runId, inputs, batch.options)],
          ['job.enqueue', () => subject.enqueue(runId, inputs, undefined, batch.options)],
          ['queue', () => m.queue(subject, runId, inputs, { delay })],
          ['queueFirst', () => m.queueFirst(subject, runId, inputs)],
        ]
        for (const [name, call] of calls) {
          const where = `batch ${n} entry ${i} ${name}`
          const outcome = await call().then((r) => r, (err: unknown) => err)
          if (!refusal) {
            expect(outcome, where).not.toBeInstanceOf(Error)
            continue
          }
          expect(outcome, where).toEqual(toEnqueueError(refusal)) // class, reason, jobId, detail, message, cause
          expect(failed.at(-1)?.error, where).toBe(outcome)
        }
      }
    }
    // The corpus reached every outcome the preflight decides, and Redis-decided ones (busy: a resource cap).
    expect([...seen].sort()).toEqual(expect.arrayContaining(['busy', 'inputs-too-large', 'inputs-unserializable', 'invalid', 'queued', 'run-id-too-large']))
  })

  it('call-level throws and the empty batch are the same as every enqueue call', async () => {
    const m = newManager({ resourceCaps: { writes: 1 } })
    const entries = [{ runId: 'r', inputs: null }]
    const cases: Array<[Partial<JobMetadata>, EnqueueOptions | undefined]> = [
      [{ lane: 'a:b' }, undefined],
      [{}, { delay: -1 }],
      [{}, { first: true, delay: 5 }],
      [{ resources: ['nope'] }, undefined],
      [{ resources: ['job'] }, undefined],
      [{ resources: 'writes' as any }, undefined],
    ]
    for (const [n, [metadata, options]] of cases.entries()) {
      const subject = new Job<any>({ jobName: 'c', ...metadata }, vi.fn(), m)
      const delay = options?.delay
      // Each call with the preflight options it corresponds to (`queue` ignores `first`, `queueFirst` implies it).
      const calls: Array<[string, EnqueueOptions | undefined, () => Promise<unknown>]> = [
        ['enqueueMany', options, () => m.enqueueMany(subject, entries, options)],
        ['enqueue', options, () => m.enqueue(subject, 'r', null, options)],
        ['job.enqueue', options, () => subject.enqueue('r', null, undefined, options)],
        ['queue', { delay }, () => m.queue(subject, 'r', null, { delay })],
        ['queueFirst', { first: true, delay }, () => m.queueFirst(subject, 'r', null, { delay })],
      ]
      for (const [name, preflightOptions, call] of calls) {
        let expected: Error | null = null
        try {
          preflightEnqueue(subject, entries, preflightOptions) // no manager argument: the bound `m`
        } catch (err) {
          expected = err as Error
        }
        const actual = await call().then(() => null, (e: unknown) => e as Error)
        expect(actual?.constructor, `case ${n} ${name}`).toBe(expected?.constructor)
        expect(actual?.message, `case ${n} ${name}`).toBe(expected?.message)
      }
    }
    const uncapped = new Job<any>({ jobName: 'c', resources: ['nope'] }, vi.fn(), m)
    expect(await m.enqueueMany(uncapped, [])).toEqual(preflightEnqueue(uncapped, []))
  })

  // The hot path reuses the preflight's serialization: each entry's inputs are stringified exactly once.
  it('a real enqueue serializes each entry\'s inputs once', async () => {
    const m = newManager({ maxInputsBytes: 1000 })
    const subject = new Job<any>({ jobName: 's' }, vi.fn())
    const spies = [vi.fn(() => ({ v: 0 })), vi.fn(() => ({ v: 1 })), vi.fn(() => ({ v: 2 }))]
    await m.enqueueMany(subject, spies.slice(0, 2).map((toJSON, i) => ({ runId: `m${i}`, inputs: { toJSON } })))
    await m.enqueue(subject, 'single', { toJSON: spies[2] })
    expect(spies.map((s) => s.mock.calls.length)).toEqual([1, 1, 1])
    const stored = await Promise.all(['s#m0', 's#m1', 's#single'].map(readRecord))
    expect(stored.map((record) => record?.inputs)).toEqual([{ v: 0 }, { v: 1 }, { v: 2 }])
  })
})
