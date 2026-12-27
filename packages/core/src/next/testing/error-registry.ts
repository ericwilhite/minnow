import { ownerErrorRegistry, sqlErrorRegistry, type ErrorRegistry } from "../owner/errors.js";

/** Every error a client rebuilds by default: the SQL errors, then the owner's own. */
export const defaultErrorRegistry: ErrorRegistry = new Map([
  ...sqlErrorRegistry,
  ...ownerErrorRegistry,
]);
