/** The completion contract of a tool-loop investigation: the end tool's texts.

    The obligation is declared in the investigation's system prefix by the SDK,
    so a host never hand-writes the control prompt; the feedback is the runtime
    correction message of a plain-text stop, which is not user input. */

/** System-prefix sentence declaring the end obligation. */
export const END_OBLIGATION = 'You must call end to complete this investigation with arguments matching its schema. Plain text does not complete it. Call end alone, never with other calls.';

/** Runtime feedback appended after a model stop that did not call end. */
export const END_FEEDBACK = 'Runtime feedback: The investigation is not complete because end was not called. Continue using the existing evidence and call end alone with arguments matching its schema when ready. Do not repeat completed tool calls merely to finish.';