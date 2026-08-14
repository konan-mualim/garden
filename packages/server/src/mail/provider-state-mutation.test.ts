import { describe, expect, it } from 'vitest'
import { MessageId, UtcTimestamp } from '@garden/core/mail'
import { projectGmailStateMutation } from './provider-state-mutation'

describe('provider state mutation projection', () => {
  it('uses the action-time read cursor and preserves unrelated state', () => {
    expect(
      projectGmailStateMutation({
        mutation: {
          addLabelIds: ['STARRED'],
          removeLabelIds: ['INBOX', 'UNREAD'],
          readThroughMessageId: MessageId.make(
            '31a93b7e-d5e6-40e2-9537-e23e37a8d6f5',
          ),
          createdAt: UtcTimestamp.make('2026-08-14T10:00:00.000Z'),
        },
        current: {
          lastReadMessageId: null,
          readAt: null,
          archivedAt: null,
          mutedAt: UtcTimestamp.make('2026-08-13T10:00:00.000Z'),
          pinned: false,
        },
      }),
    ).toEqual({
      lastReadMessageId: '31a93b7e-d5e6-40e2-9537-e23e37a8d6f5',
      readAt: '2026-08-14T10:00:00.000Z',
      archivedAt: '2026-08-14T10:00:00.000Z',
      mutedAt: '2026-08-13T10:00:00.000Z',
      pinned: true,
    })
  })
})
