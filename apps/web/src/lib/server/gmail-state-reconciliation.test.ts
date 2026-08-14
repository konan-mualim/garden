import { Effect } from 'effect'
import { describe, expect, it } from 'vitest'
import {
  ConversationId,
  MailSyncAccountId,
  MemberId,
  UtcTimestamp,
  WorkspaceId,
} from '@garden/core/mail'
import {
  definitiveGmailMutationFailureCode,
  reconcileGmailStateMutationSequence,
} from './gmail-state-reconciliation'
import type { GmailStateMutation } from '@garden/server/mail'

const mutation = (id: string, createdAt: string): GmailStateMutation => ({
  id,
  workspaceId: WorkspaceId.make('e0d06708-dc2d-4d8b-83d1-209ce463ea8c'),
  syncAccountId: MailSyncAccountId.make('c9c06be9-ed37-4a93-b2dd-3747b8a9cd08'),
  conversationId: ConversationId.make('715cab4c-dcb9-46bb-a53f-c50827a9e7ca'),
  memberId: MemberId.make('7178a1e8-c963-4842-9493-e80bb4c92d24'),
  agentId: null,
  idempotencyKey: id,
  providerThreadId: 'thread-1',
  addLabelIds: ['INBOX'],
  removeLabelIds: [],
  readThroughMessageId: null,
  status: 'pending',
  failureCode: null,
  completedAt: null,
  createdAt: UtcTimestamp.make(createdAt),
})

describe('Gmail state reconciliation', () => {
  it('finishes retained mutations serially in repository order', async () => {
    const observed: string[] = []
    await Effect.runPromise(
      reconcileGmailStateMutationSequence(
        [
          mutation('first', '2026-08-14T10:00:00.000Z'),
          mutation('second', '2026-08-14T10:00:01.000Z'),
        ],
        (item) =>
          Effect.sync(() => {
            observed.push(item.id)
          }),
      ),
    )
    expect(observed).toEqual(['first', 'second'])
  })

  it('terminalizes definitive provider rejections but retains transient work', () => {
    expect(
      definitiveGmailMutationFailureCode({
        _tag: 'GmailApiError',
        reason: 'unauthorized',
      }),
    ).toBe('unauthorized')
    expect(
      definitiveGmailMutationFailureCode({
        _tag: 'GmailApiError',
        reason: 'transport',
      }),
    ).toBeNull()
    expect(
      definitiveGmailMutationFailureCode({
        _tag: 'GmailApiError',
        reason: 'rejected',
        statusCode: 400,
      }),
    ).toBe('rejected')
    expect(
      definitiveGmailMutationFailureCode({
        _tag: 'GmailApiError',
        reason: 'rejected',
        statusCode: 429,
      }),
    ).toBeNull()
    expect(
      definitiveGmailMutationFailureCode({
        _tag: 'GmailApiError',
        reason: 'rejected',
        statusCode: 503,
      }),
    ).toBeNull()
    expect(
      definitiveGmailMutationFailureCode({
        _tag: 'ExecutorUnavailableError',
      }),
    ).toBeNull()
  })
})
