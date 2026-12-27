/**
 * Ids of tables that every database has and no catalog lists. A frame or root may hold their rows
 * without a catalog entry; ids a catalog gives are counted from 1 and stay below.
 */
export const RESERVED_TABLE_IDS = 0x7fff_ff00;

/** The stored key forwards (access/key-forwards.ts). */
export const KEY_FORWARDS_TABLE_ID = RESERVED_TABLE_IDS;
export const KEY_FORWARDS_SCHEMA_VERSION = 1;
