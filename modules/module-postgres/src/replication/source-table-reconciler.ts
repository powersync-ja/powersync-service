import { storage } from '@powersync/service-core';

const SENDS_COMPLETE_ROWS_KEY = 'sendsCompleteRows';

function readSendsCompleteRows(metadata: storage.JsonValue): boolean | undefined {
  if (metadata != null && typeof metadata === 'object' && !Array.isArray(metadata)) {
    const value = (metadata as Record<string, storage.JsonValue>)[SENDS_COMPLETE_ROWS_KEY];
    if (typeof value === 'boolean') {
      return value;
    }
  }
  return undefined;
}

function sendsCompleteRowsMetadata(value: boolean | undefined): storage.JsonValue {
  return value == null ? null : { [SENDS_COMPLETE_ROWS_KEY]: value };
}

function withSendsCompleteRows(
  candidate: storage.SourceTableCandidate,
  value: boolean | undefined
): storage.SourceTableCandidate {
  if (value == null) {
    return candidate;
  }
  const existing = candidate.sourceMetadata;
  const base =
    existing != null && typeof existing === 'object' && !Array.isArray(existing)
      ? (existing as Record<string, storage.JsonValue>)
      : {};
  return candidate.withSourceMetadata({ ...base, [SENDS_COMPLETE_ROWS_KEY]: value });
}

/**
 * Postgres source-table reconciliation.
 *
 * `sendsCompleteRows` is deliberately not part of the shared source identity: a table can keep
 * the same replica id columns while changing whether Postgres sends complete rows. With
 * `replica_identity_full_use_primary_key`, REPLICA IDENTITY FULL and DEFAULT both resolve to
 * the primary key, so switching between them would otherwise reuse the snapshot-complete
 * SourceTable. Once a table stops sending complete rows, current_data is no longer populated
 * and later partial updates lose unchanged TOASTed values, so a true -> false transition must
 * resolve to a new SourceTable and re-snapshot.
 *
 * The last seen value is tracked in `source_metadata`. Records written before this tracking
 * existed have no metadata and keep the previous reuse behavior.
 */
export const postgresSourceTableReconciler: storage.SourceTableCandidateReconciler = ({ source, candidates }) => {
  const compatibleTables: storage.SourceTableCandidate[] = [];
  const incompatibleTables: storage.SourceTableCandidate[] = [];

  for (const candidate of candidates) {
    const previous = readSendsCompleteRows(candidate.sourceMetadata);
    const stopsSendingCompleteRows = previous === true && source.sendsCompleteRows === false;
    if (!stopsSendingCompleteRows && storage.sourceIdentityCompatible(source, candidate)) {
      compatibleTables.push(withSendsCompleteRows(candidate, source.sendsCompleteRows));
    } else {
      incompatibleTables.push(candidate);
    }
  }

  return {
    compatibleTables,
    incompatibleTables,
    newTableValues: { sourceMetadata: sendsCompleteRowsMetadata(source.sendsCompleteRows) }
  };
};
