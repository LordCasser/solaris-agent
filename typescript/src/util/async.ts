/** L0 shared async control helpers (abort-racing without cross-layer type cycles). */

/** Race `promise` against an `AbortSignal`, returning `'aborted'` if the signal fires first. */
export async function raceWithAbort<T>(promise: Promise<T>, signal: AbortSignal): Promise<T | 'aborted'> {
  if (signal.aborted) {
    void promise.catch(() => undefined);
    return 'aborted';
  }
  return await new Promise<T | 'aborted'>((resolve, reject) => {
    const onAbort = (): void => resolve('aborted');
    signal.addEventListener('abort', onAbort, { once: true });
    promise.then(
      val => {
        signal.removeEventListener('abort', onAbort);
        resolve(val);
      },
      err => {
        signal.removeEventListener('abort', onAbort);
        reject(err);
      },
    );
  });
}
