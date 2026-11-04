/** Input record status vocabularies shared by the session coordination modules. */

/** Statuses that closed an input for good; a saved decision cannot be overwritten. */
export const TERMINAL: readonly string[] = ['completed', 'failed', 'cancelled'];

/** Terminal statuses plus an interactive input that was never included in a turn. */
export const FINISHED: readonly string[] = [...TERMINAL, 'discarded'];

/** Every status an input never changes again from, including the blocked checkpoint. */
export const SETTLED: readonly string[] = [...FINISHED, 'blocked'];