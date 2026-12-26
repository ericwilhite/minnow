/**
 * Reports an error that an app's own listener threw, as the browser does for an event listener:
 * through `reportError`, or as an uncaught exception where there is none (Node). The caller goes on.
 */
export function reportListenerError(error: unknown): void {
  if (typeof reportError === "function") reportError(error);
  else
    queueMicrotask(() => {
      throw error;
    });
}
