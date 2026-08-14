import { describe, expect, it } from 'vitest'
import {
  isEnumeratedGmailMessageMissing,
  planMailImportCursor,
} from './mail-import-workflow-state'

describe('Gmail import Workflow state', () => {
  it('resumes a frozen run from its persisted checkpoint', () => {
    expect(
      planMailImportCursor({
        status: 'importing',
        checkpointHistoryId: 'history-at-enumeration',
      }),
    ).toEqual({
      _tag: 'Resume',
      checkpointHistoryId: 'history-at-enumeration',
    })
  })

  it('resumes a legacy frozen run without inventing a newer checkpoint', () => {
    expect(
      planMailImportCursor({
        status: 'importing',
        checkpointHistoryId: null,
      }),
    ).toEqual({ _tag: 'Resume', checkpointHistoryId: null })
  })

  it('classifies only an enumerated raw-message 404 as a settled deletion', () => {
    expect(
      isEnumeratedGmailMessageMissing({
        _tag: 'GmailApiError',
        operation: 'getRawMessage',
        reason: 'not_found',
      }),
    ).toBe(true)
    expect(
      isEnumeratedGmailMessageMissing({
        _tag: 'GmailApiError',
        operation: 'listHistory',
        reason: 'not_found',
      }),
    ).toBe(false)
    expect(
      isEnumeratedGmailMessageMissing({
        _tag: 'GmailApiError',
        operation: 'getRawMessage',
        reason: 'transport',
      }),
    ).toBe(false)
  })
})
