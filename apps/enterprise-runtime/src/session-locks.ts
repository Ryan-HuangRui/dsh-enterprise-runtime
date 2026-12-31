/** Per-session async mutex queue preventing mount/attach/chat/evict/shutdown races. */

/** Serializes short critical sections per `sessionId` while deleting idle keys to keep memory bounded. */
export class SessionLockQueue {
  private readonly locks = new Map<string, Promise<void>>()

  /** Run `fn` exclusively with respect to other operations on the same `sessionId`. */
  async run<T>(sessionId: string, fn: () => Promise<T>): Promise<T> {
    const previous = this.locks.get(sessionId) ?? Promise.resolve()
    const deferred = Promise.withResolvers<void>()
    const current = previous.catch(() => undefined).then(() => deferred.promise)
    this.locks.set(sessionId, current)
    await previous.catch(() => undefined)
    try {
      return await fn()
    } finally {
      deferred.resolve()
      if (this.locks.get(sessionId) === current) {
        this.locks.delete(sessionId)
      }
    }
  }

  /** Number of session keys currently holding or queuing a lifecycle lock (0 when idle). */
  get activeLockCount(): number {
    return this.locks.size
  }
}

/** Await `promise` up to `timeoutMs`, returning `undefined` on timeout without leaking timers. */
export async function waitWithTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T | undefined> {
  if (timeoutMs <= 0) return undefined
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      promise,
      new Promise<undefined>((resolve) => { timer = setTimeout(() => { resolve(undefined) }, timeoutMs) }),
    ])
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
}
