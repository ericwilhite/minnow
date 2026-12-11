/** Header identity checks shared by read-only native preflight and log decoding. No payload parse. */
import { requireHeader, type FormatErrorType } from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { StoreCorruptionError, LOG_HEADER_SLOT_BYTES } from "./contract.js";

/** Empty/torn slots (including nonzero trailing padding) are recoverable; intact unknown formats are typed refusals. */
export function validLogHeaderEnvelope(
  bytes: Uint8Array | null,
  ErrorType: FormatErrorType = StoreCorruptionError,
): boolean {
  if (bytes === null || bytes.length < 52 || bytes.length > LOG_HEADER_SLOT_BYTES) return false;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (view.getUint32(48, true) !== xxHash32(bytes, 0, 0, 48)) return false;
  requireHeader("logHeader", bytes, ErrorType);
  for (let at = 52; at < bytes.length; at++) if (bytes[at] !== 0) return false;
  return true;
}

/** True when bytes 0..48 form a checksummed valid header but unchecksummed padding (52..length) is nonzero. */
export function hasCorruptLogHeaderPadding(
  bytes: Uint8Array | null,
  ErrorType: FormatErrorType = StoreCorruptionError,
): boolean {
  if (bytes === null || bytes.length < 52 || bytes.length > LOG_HEADER_SLOT_BYTES) return false;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (view.getUint32(48, true) !== xxHash32(bytes, 0, 0, 48)) return false;
  requireHeader("logHeader", bytes, ErrorType);
  for (let at = 52; at < bytes.length; at++) if (bytes[at] !== 0) return true;
  return false;
}

/**
 * Validates both log header slots together: intact unknown formats refuse immediately,
 * nonzero padding in one slot falls back to an intact sibling, and corrupt padding with
 * no valid sibling refuses with `ErrorType`.
 */
export function checkLogHeaderSlots(
  slots: readonly [Uint8Array | null, Uint8Array | null],
  ErrorType: FormatErrorType = StoreCorruptionError,
): void {
  let valid = 0;
  let corruptPadding = 0;
  for (const slot of slots) {
    if (validLogHeaderEnvelope(slot, ErrorType)) valid++;
    else if (hasCorruptLogHeaderPadding(slot, ErrorType)) corruptPadding++;
  }
  if (corruptPadding > 0 && valid === 0) throw new ErrorType("Nonzero reserved log header padding");
}

/** Extracts `rootSequence` (u53 at bytes 40..48) from a valid log header slot, or null if invalid/torn. */
export function logHeaderRootSequence(
  bytes: Uint8Array | null,
  ErrorType: FormatErrorType = StoreCorruptionError,
): number | null {
  if (bytes === null || !validLogHeaderEnvelope(bytes, ErrorType)) return null;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const high = view.getUint32(44, true);
  if (high > 0x1f_ffff) return null;
  return view.getUint32(40, true) + high * 2 ** 32;
}
