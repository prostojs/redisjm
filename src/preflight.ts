import { RedisJMEnqueueError } from './errors'
import { getBoundManager } from './job'
import type { Job } from './job'
import { MAINTENANCE_JOB_NAME } from './maintenance'
import type { RedisJM } from './redisjm'
import type { EnqueueOptions, EnqueueRefusal, JobMetadata, RedisJMOptions, ResolvedRedisJMOptions } from './types'
import { nonNegativeInt, positiveOrZero, toError } from './utils'

/** Lane and resource names: no `#` / `:` / empty (they become key infixes). */
const NAME_RE = /^[A-Za-z0-9_-]+$/

/** `EnqueueResult.limitedBy` of a job's own `maxInFlight` — so it is not a valid resource name. */
const JOB_LIMIT = 'job'

/** Library default of `RedisJMOptions.maxRunIdBytes`. */
const DEFAULT_MAX_RUN_ID_BYTES = 1024

/** The manager-level limits an enqueue applies, resolved (defaults applied, normalized). */
export type EnqueueLimits = Pick<ResolvedRedisJMOptions, 'maxInputsBytes' | 'maxRunIdBytes' | 'resourceCaps'>

/** Whether `name` is a valid lane name: matches `NAME_RE` (key-safe) and has no reserved `__` prefix. */
function isLaneName(name: unknown): name is string {
  return typeof name === 'string' && NAME_RE.test(name) && !name.startsWith('__')
}

/** Whether `name` is a valid resource name (see `JobMetadata.resources`): a lane name other than `'job'`. */
export function isResourceName(name: unknown): name is string {
  return isLaneName(name) && name !== JOB_LIMIT
}

/** Throws a `TypeError` (prefixed with `context`) unless `name` is a valid resource name; returns it. */
export function assertResourceName(name: unknown, context: string): string {
  if (!isResourceName(name)) {
    throw new TypeError(`${context}: resource name "${String(name)}" is invalid — it must match ${String(NAME_RE)}, must not start with "__" and must not be "${JOB_LIMIT}"`)
  }
  return name
}

/** Normalizes the `resourceCaps` option, throwing a `TypeError` on a bad name or cap. */
function normalizeResourceCaps(caps: Record<string, number> | undefined): Record<string, number> {
  const out: Record<string, number> = {}
  for (const [name, value] of Object.entries(caps ?? {})) {
    assertResourceName(name, 'resourceCaps')
    const cap = nonNegativeInt(value)
    if (cap === undefined) throw new TypeError(`resourceCaps["${name}"] must be a finite number >= 0, got ${String(value)}`)
    out[name] = cap
  }
  return out
}

/**
 * Resolves the manager-level enqueue limits from options: `maxInputsBytes` (default `0` = off),
 * `maxRunIdBytes` (default `1024`; `0` = off) and `resourceCaps` (validated, floored). The single
 * definition shared by the `RedisJM` constructor and {@link preflightEnqueue}.
 */
export function resolveEnqueueLimits(options?: Pick<RedisJMOptions, keyof EnqueueLimits>): EnqueueLimits {
  return {
    maxInputsBytes: positiveOrZero(options?.maxInputsBytes),
    maxRunIdBytes: options?.maxRunIdBytes === undefined ? DEFAULT_MAX_RUN_ID_BYTES : positiveOrZero(options.maxRunIdBytes),
    resourceCaps: normalizeResourceCaps(options?.resourceCaps),
  }
}

/** An effective size limit: the job's value wins over the manager's; `0` = unlimited. */
function effectiveLimit(jobValue: number | undefined, managerValue: number): number {
  return jobValue !== undefined ? positiveOrZero(jobValue) : managerValue
}

/**
 * Validates a lane name on the write paths. The default lane (`undefined`) and the internal
 * maintenance job are exempt (the latter owns the reserved `__maintenance` lane, assigned in a
 * later step); every other lane must match `^[A-Za-z0-9_-]+$` (no `#`, `:`, empty) and must not
 * start with `__` (reserved).
 */
export function validateLane(lane: string | undefined, jobName: string): void {
  if (lane === undefined) return
  if (jobName === MAINTENANCE_JOB_NAME) return
  if (!isLaneName(lane)) {
    throw new Error(`Lane "${lane}" is invalid — lane names must match ${String(NAME_RE)} and must not start with "__" (reserved)`)
  }
}

/**
 * `resolveDeclaredResources` results per job name (a manager's, for one fixed `resourceCaps`), with the
 * declared array they were resolved from and a copy of its items.
 */
export type ResourceCache = Map<string, { declared: unknown; snapshot: unknown[]; resources: string[] }>

/** Whether `a` and `b` hold the same items in the same order. */
function sameItems(a: readonly unknown[], b: readonly unknown[]): boolean {
  return a.length === b.length && a.every((item, i) => item === b[i])
}

/**
 * A job's declared resources (`JobMetadata.resources`), deduped in declaration order. Throws on a bad
 * name or a resource without a cap in `resourceCaps` — a typo there would otherwise leave the cap
 * silently unenforced. With `cache`, a job whose declared array still holds the same names is not
 * re-checked (the array is the caller's and may be mutated in place, so a hit needs both).
 */
export function resolveDeclaredResources(meta: JobMetadata, resourceCaps: Record<string, number>, cache?: ResourceCache): string[] {
  const declared = meta.resources
  if (declared === undefined) return []
  const cached = cache?.get(meta.jobName)
  if (cached && cached.declared === declared && sameItems(cached.snapshot, declared)) return cached.resources
  if (!Array.isArray(declared)) throw new TypeError(`job "${meta.jobName}": resources must be an array of names`)
  const out: string[] = []
  for (const name of declared) {
    assertResourceName(name, 'resource')
    if (!(name in resourceCaps)) {
      throw new Error(`job "${meta.jobName}" declares resource "${name}" but this manager's resourceCaps has no cap for it`)
    }
    if (!out.includes(name)) out.push(name)
  }
  cache?.set(meta.jobName, { declared, snapshot: [...declared], resources: out })
  return out
}

/** What the client-side half of an enqueue decided for a non-empty batch (see {@link runPreflight}). */
export interface Preflight {
  /** The job's metadata (one copy per call). */
  meta: JobMetadata
  /** The job's resolved resources. */
  resources: string[]
  /** Per entry: its stored jobId (`"jobName#runId"`, a numeric runId in its string form). */
  jobIds: string[]
  /** Per entry: its refusal, or `undefined` when it is to be sent to Redis. Every slot is set (no holes). */
  refusals: Array<EnqueueRefusal | undefined>
  /**
   * Per entry that passed: its serialized inputs (`undefined` = no inputs key, as `JSON.stringify`
   * omits it), so the record write reuses them and an enqueue stringifies the inputs exactly once.
   */
  inputsJson: Array<string | undefined>
}

/**
 * The client-side half of every enqueue — `RedisJM.enqueue` / `enqueueMany` / `queue` / `queueFirst`
 * run exactly this before any Redis traffic, and {@link preflightEnqueue} is a thin wrapper over it.
 *
 * Call level, in order (each throws): lane, `delay`, `first` + `delay`; then an empty batch returns
 * `undefined` with nothing else checked; then the job's `resources` (memoized in `resourceCache` when
 * given — the manager passes its own). Per entry, in order: runId bytes → serializability → inputs bytes →
 * `validate` (a throwing validator propagates as is). The first failed check is the entry's refusal and
 * the later ones don't run for it.
 */
export function runPreflight<TInputs>(
  job: Job<TInputs, any>,
  entries: ReadonlyArray<{ runId: string; inputs: TInputs }>,
  delay: number | undefined,
  first: boolean,
  limits: EnqueueLimits,
  resourceCache?: ResourceCache,
): Preflight | undefined {
  // Authoritative lane validation: the producer path never goes through registerJob, so validate
  // here (before any Redis write) as well as at registration.
  validateLane(job.getLane(), job.getName())
  if (delay !== undefined) {
    if (!Number.isFinite(delay) || delay < 0) {
      throw new TypeError(`queue(options.delay): delay must be a finite number >= 0, got ${String(delay)}`)
    }
    // A priority insert stages the run at the FRONT of the live queue; there is no "front" of a
    // time-ordered delayed set, so combining the two is contradictory — reject it.
    if (delay > 0 && first) {
      throw new TypeError('queueFirst() / enqueue({ first: true }) cannot be combined with a delay — a priority insert cannot be delayed')
    }
  }
  if (entries.length === 0) return undefined

  const meta = job.getMetadata()
  const { jobName } = meta
  // Before any entry is judged: an undeclared resource is a configuration error, not a per-entry result.
  const resources = resolveDeclaredResources(meta, limits.resourceCaps, resourceCache)
  const maxInputsBytes = effectiveLimit(meta.maxInputsBytes, limits.maxInputsBytes)
  const maxRunIdBytes = effectiveLimit(meta.maxRunIdBytes, limits.maxRunIdBytes)
  // Built once per entry (`getJobId` is the single source of the stored jobId; a numeric runId from a JS
  // caller becomes its string form there) — the runId size is measured from it.
  const jobIds = entries.map(({ runId }) => job.getJobId(runId))
  const jobIdPrefixBytes = Buffer.byteLength(jobName, 'utf8') + 1
  // Sized once; every `refusals` slot is written below (so it has no holes), `inputsJson` only for passes.
  const refusals: Array<EnqueueRefusal | undefined> = new Array(entries.length)
  const inputsJson: Array<string | undefined> = new Array(entries.length)
  for (let i = 0; i < entries.length; i++) {
    const { runId, inputs } = entries[i]
    const jobId = jobIds[i]
    // Every entry check runs BEFORE any Redis traffic (one oversized payload must not be what fills
    // Redis). The runId first, before serializing: it is stored ~6 times per live run, so its own bound. A
    // UTF-16 code unit is at most 3 UTF-8 bytes, so a runId short enough can't exceed it — no need to measure.
    if (maxRunIdBytes > 0 && (jobId.length - jobName.length - 1) * 3 > maxRunIdBytes) {
      const size = Buffer.byteLength(jobId, 'utf8') - jobIdPrefixBytes
      if (size > maxRunIdBytes) {
        refusals[i] = { status: 'run-id-too-large', jobId, size, limit: maxRunIdBytes }
        continue
      }
    }
    let json: string | undefined
    try {
      json = JSON.stringify(inputs) as string | undefined
    } catch (err) {
      refusals[i] = { status: 'inputs-unserializable', jobId, error: toError(err) }
      continue
    }
    if (maxInputsBytes > 0) {
      const size = Buffer.byteLength(json ?? '', 'utf8')
      if (size > maxInputsBytes) {
        refusals[i] = { status: 'inputs-too-large', jobId, size, limit: maxInputsBytes }
        continue
      }
    }
    // The job's own payload contract, after the built-in checks: only a non-empty string refuses. A
    // throwing validator propagates as is (a programmer error): nothing of this call has been written yet.
    const invalid = meta.validate?.({ runId, inputs })
    if (typeof invalid === 'string' && invalid !== '') {
      refusals[i] = { status: 'invalid', jobId, reason: invalid }
      continue
    }
    refusals[i] = undefined
    inputsJson[i] = json
  }
  return { meta, resources, jobIds, refusals, inputsJson }
}

/**
 * The client-side half of `enqueue` / `enqueueMany` / `queue` / `queueFirst`, exactly as that call runs
 * it, with no Redis. It throws what such a call throws before contacting Redis: a bad lane (`Error`), a
 * bad `delay` or `first` + `delay` (`TypeError`), an invalid or uncapped `resources` entry
 * (`TypeError` / `Error`), or a throwing `validate`. It returns, per entry in order, the refusal
 * `enqueueMany` would report (checked in order: `run-id-too-large` → `inputs-unserializable` →
 * `inputs-too-large` → `invalid`), or `undefined` when the entry would be sent to Redis. An empty
 * `entries` returns `[]` without validating `resources`, like `enqueueMany`. Pass `first: true` to check
 * a `queueFirst`.
 *
 * The manager-level limits (`maxRunIdBytes`, `maxInputsBytes`, `resourceCaps`) come from, in order:
 * 1. `manager`: a `RedisJM` (its resolved options), or the options you configure one with (normalized
 *    like the constructor does, so a bad `resourceCaps` entry throws a `TypeError`);
 * 2. when omitted, the manager `job.enqueue()` would use — the job's default manager (`createJob`, the
 *    `Job` constructor's `manager`, or `setDefaultManager`);
 * 3. with neither, the library defaults (`maxRunIdBytes` 1024, `maxInputsBytes` 0 = off, `resourceCaps` {}).
 *
 * The job's own `maxRunIdBytes` / `maxInputsBytes` win, and `0` disables a limit. Dedupe, `maxInFlight`,
 * resource caps and lane caps are decided atomically in Redis and are NOT part of this result.
 *
 * In any given version this is the code an enqueue runs before Redis, not a copy. It calls the job's
 * `validate` and serializes the inputs, so a preflight followed by a real enqueue does both twice: keep
 * `validate` (and any `toJSON`) free of side effects.
 *
 * @since 0.5.2
 * @example
 * ```ts
 * const job = manager.createJob({ jobName: 'sync', maxInputsBytes: 65_536 }, sync)
 * const refused = preflightEnqueue(job, entries).filter((r) => r !== undefined) // decided without touching Redis
 * ```
 */
export function preflightEnqueue<TInputs>(
  job: Job<TInputs, any>,
  entries: ReadonlyArray<{ runId: string; inputs: TInputs }>,
  options?: EnqueueOptions,
  manager?: RedisJM | Pick<RedisJMOptions, keyof EnqueueLimits>,
): Array<EnqueueRefusal | undefined> {
  const source = manager ?? getBoundManager(job)
  const limits = isManager(source) ? source.getOptions() : resolveEnqueueLimits(source)
  return runPreflight(job, entries, options?.delay, !!options?.first, limits)?.refusals ?? []
}

/** Whether `value` is a manager, whose options are resolved already (duck-typed: one from another copy of this package counts). */
function isManager(value: unknown): value is RedisJM {
  return typeof (value as RedisJM | undefined)?.getOptions === 'function'
}

/**
 * The `RedisJMEnqueueError` a single enqueue throws for `refusal`: same reason, jobId, message, cause,
 * and `detail` (the validator's string for `'invalid'`). Anything that isn't an {@link EnqueueRefusal}
 * (e.g. a `'busy'` result) throws a `TypeError`.
 *
 * @since 0.5.2
 * @example
 * ```ts
 * const [refusal] = preflightEnqueue(job, [{ runId, inputs }])
 * if (refusal) throw toEnqueueError(refusal) // what `job.enqueue(runId, inputs)` would throw
 * ```
 */
export function toEnqueueError(refusal: EnqueueRefusal): RedisJMEnqueueError {
  switch (refusal.status) {
    case 'run-id-too-large':
      return new RedisJMEnqueueError(refusal.status, refusal.jobId, new Error(`runId is ${refusal.size} bytes, limit is ${refusal.limit}`))
    case 'inputs-too-large':
      return new RedisJMEnqueueError(refusal.status, refusal.jobId, new Error(`serialized inputs are ${refusal.size} bytes, limit is ${refusal.limit}`))
    case 'inputs-unserializable':
      return new RedisJMEnqueueError(refusal.status, refusal.jobId, refusal.error)
    case 'invalid':
      return new RedisJMEnqueueError(refusal.status, refusal.jobId, new Error(`rejected by validate: ${refusal.reason}`), refusal.reason)
    default: {
      // A new refusal status is a compile error here; a JS caller passing a non-refusal gets a TypeError.
      const unexpected: never = refusal
      throw new TypeError(`toEnqueueError(): status "${String((unexpected as { status: unknown }).status)}" is not a pre-Redis refusal`)
    }
  }
}
