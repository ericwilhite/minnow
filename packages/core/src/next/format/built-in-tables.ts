/**
 * Ids of tables that every database has and no catalog lists. A frame or root may hold their rows
 * without a catalog entry; ids a catalog gives are counted from 1 and stay below.
 */
import { DURABLE_CODECS } from "../durable-format.js";

export const RESERVED_TABLE_IDS = 0x7fff_ff00;

/** The stored key forwards (access/key-forwards.ts). */
export const { tableId: KEY_FORWARDS_TABLE_ID, schemaVersion: KEY_FORWARDS_SCHEMA_VERSION } =
  DURABLE_CODECS.keyForwards;
