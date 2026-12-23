/**
 * Types for `post-fn.mjs`, which is plain ESM so it runs with no build step,
 * while the suite that imports it is typechecked.
 */

/** The wire id for a serverFn export, read from the built registry. */
export function serverFnId(name: string): string;

/** The id `infra.test.ts` posts a message through. */
export function postMessageFnId(): string;
