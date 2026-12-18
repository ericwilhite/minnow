/** Header identity checks shared by read-only native preflight and log decoding. No payload parse. */
import {
  DURABLE_FORMATS,
  DurableFormatError,
  requireHeader,
  type FormatErrorType,
} from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { StoreCorruptionError, LOG_HEADER_SLOT_BYTES } from "./contract.js";

const LOG_HEADER = DURABLE_FORMATS.logHeader;

/**
 * A checksummed header's identity (magic and version) is a format statement, not damage: any
 * other value is a log written by another Minnow, refused as `DurableFormatError` whatever
 * `ErrorType` the caller reports damage with. Reserved bits stay `ErrorType`.
 */
function requireLogHeader(bytes: Uint8Array, ErrorType: FormatErrorType): void {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const magic = view.getUint32(0, true);
  const version = view.getUint32(4, true);
  if (magic !== LOG_HEADER.magic || version !== LOG_HEADER.version)
    throw new DurableFormatError(
      magic === LOG_HEADER.magic
        ? `Log header version ${String(version)} is not supported (this build reads version ${String(LOG_HEADER.version)})`
        : "Unknown log header identity",
    );
  requireHeader("logHeader", bytes, ErrorType);
}

/** Empty/torn slots (including nonzero trailing padding) are recoverable; an intact header of
 * another version is `DurableFormatError`, intact nonzero reserved bits are `ErrorType`. */
export function validLogHeaderEnvelope(
  bytes: Uint8Array | null,
  ErrorType: FormatErrorType = StoreCorruptionError,
): boolean {
  if (bytes === null || bytes.length < 52 || bytes.length > LOG_HEADER_SLOT_BYTES) return false;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (view.getUint32(48, true) !== xxHash32(bytes, 0, 0, 48)) return false;
  requireLogHeader(bytes, ErrorType);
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
  requireLogHeader(bytes, ErrorType);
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
