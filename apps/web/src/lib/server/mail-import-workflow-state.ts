import type { MailSyncRun } from '@garden/core/mail'

export const GMAIL_MESSAGE_REMOVED_AFTER_ENUMERATION =
  'Gmail message was removed after import enumeration.'

export type MailImportCursorPlan =
  | { readonly _tag: 'Enumerate' }
  | {
      readonly _tag: 'Resume'
      readonly checkpointHistoryId: string | null
    }

/**
 * Makes continuation cursor ownership explicit before any provider request.
 * Frozen runs never sample a newer Gmail profile. Runs created after the
 * checkpoint migration advance from their persisted cursor; legacy frozen
 * runs finish their exact workset without advancing history, so the next run
 * safely re-enumerates instead of skipping mail received during the old run.
 */
export const planMailImportCursor = (
  run: Pick<MailSyncRun, 'status' | 'checkpointHistoryId'>,
): MailImportCursorPlan => {
  if (run.status !== 'importing') return { _tag: 'Enumerate' }
  return {
    _tag: 'Resume',
    checkpointHistoryId: run.checkpointHistoryId,
  }
}

/** A 404 for the exact enumerated message is a settled provider deletion. */
export const isEnumeratedGmailMessageMissing = (error: unknown): boolean =>
  typeof error === 'object' &&
  error !== null &&
  '_tag' in error &&
  error._tag === 'GmailApiError' &&
  'operation' in error &&
  error.operation === 'getRawMessage' &&
  'reason' in error &&
  error.reason === 'not_found'
