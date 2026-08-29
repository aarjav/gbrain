/**
 * Transcript projection schema version.
 *
 * Kept in a dependency-free module because connector watermark identity must
 * change whenever transcript rendering semantics change. Importing render.ts
 * from the connector scheduler would otherwise pull the full rendering stack
 * into lightweight status and scheduling paths.
 */
export const TRANSCRIPT_IMPORT_VERSION = 2;
