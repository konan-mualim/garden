import type { GardenDatabase } from '@garden/db'
import {
  mailConversationMessage,
  mailConversationState,
  mailProviderStateMutation,
} from '@garden/db/schema'
import {
  ConversationId,
  AgentId,
  MailSyncAccountId,
  MemberId,
  MessageId,
  UtcTimestamp,
  WorkspaceId,
} from '@garden/core/mail'
import { and, asc, eq } from 'drizzle-orm'
import { Effect, Schema } from 'effect'
import {
  ConversationActorState,
  MailProviderStateMutationBusyError,
  MailRepositoryInvariantError,
  MailRepositoryNotFoundError,
} from './repository/contracts.ts'
import {
  databaseEffect,
  decodeRow,
  inTransaction,
  requireConversationAccess,
  timestamp,
} from './repository/shared.ts'

export const GmailStateLabel = Schema.Literals(['INBOX', 'UNREAD', 'STARRED'])
export type GmailStateLabel = typeof GmailStateLabel.Type

export const GmailStateMutation = Schema.Struct({
  id: Schema.String,
  workspaceId: WorkspaceId,
  syncAccountId: MailSyncAccountId,
  conversationId: ConversationId,
  memberId: MemberId,
  agentId: Schema.NullOr(AgentId),
  idempotencyKey: Schema.String,
  providerThreadId: Schema.String,
  addLabelIds: Schema.Array(GmailStateLabel),
  removeLabelIds: Schema.Array(GmailStateLabel),
  readThroughMessageId: Schema.NullOr(MessageId),
  status: Schema.Literals(['pending', 'completed', 'failed']),
  failureCode: Schema.NullOr(Schema.String),
  completedAt: Schema.NullOr(UtcTimestamp),
  createdAt: UtcTimestamp,
})
export interface GmailStateMutation extends Schema.Schema.Type<
  typeof GmailStateMutation
> {}

export type BeginGmailStateMutationInput = {
  readonly workspaceId: typeof WorkspaceId.Type
  readonly syncAccountId: typeof MailSyncAccountId.Type
  readonly conversationId: typeof ConversationId.Type
  readonly memberId: typeof MemberId.Type
  readonly agentId: typeof AgentId.Type | null
  readonly idempotencyKey: string
  readonly providerThreadId: string
  readonly addLabelIds: readonly GmailStateLabel[]
  readonly removeLabelIds: readonly GmailStateLabel[]
  readonly readThroughMessageId: typeof MessageId.Type | null
}

/** Converts one persisted intent row into the public reconciliation contract. */
const mutationValue = (
  row: typeof mailProviderStateMutation.$inferSelect,
): unknown => ({
  id: row.id,
  workspaceId: row.workspaceId,
  syncAccountId: row.syncAccountId,
  conversationId: row.conversationId,
  memberId: row.memberId,
  agentId: row.agentId,
  idempotencyKey: row.idempotencyKey,
  providerThreadId: row.providerThreadId,
  addLabelIds: row.addLabelIds,
  removeLabelIds: row.removeLabelIds,
  readThroughMessageId: row.readThroughMessageId,
  status: row.status,
  failureCode: row.failureCode,
  completedAt: timestamp(row.completedAt),
  createdAt: row.createdAt.toISOString(),
})

/** Rejects accidental reuse of an idempotency key for different provider work. */
const sameMutation = (
  stored: typeof mailProviderStateMutation.$inferSelect,
  input: BeginGmailStateMutationInput,
): boolean =>
  stored.syncAccountId === input.syncAccountId &&
  stored.conversationId === input.conversationId &&
  stored.memberId === input.memberId &&
  stored.agentId === input.agentId &&
  stored.providerThreadId === input.providerThreadId &&
  stored.readThroughMessageId === input.readThroughMessageId &&
  stored.addLabelIds.join('\u0000') === input.addLabelIds.join('\u0000') &&
  stored.removeLabelIds.join('\u0000') === input.removeLabelIds.join('\u0000')

/**
 * Durably records an authorized Gmail mutation before any provider side
 * effect. Reusing a key returns the exact original command, making approval
 * and request retries converge on one replayable intent.
 */
export const beginGmailStateMutation = Effect.fn(
  'MailProviderStateMutation.begin',
)(function* (db: GardenDatabase, input: BeginGmailStateMutationInput) {
  return yield* inTransaction(db, 'beginGmailStateMutation', (tx) =>
    Effect.gen(function* () {
      yield* requireConversationAccess(tx, {
        workspaceId: input.workspaceId,
        conversationId: input.conversationId,
        actor: { _tag: 'Member', memberId: input.memberId },
        write: true,
        operation: 'beginGmailStateMutation.authorize',
      })
      if (input.readThroughMessageId !== null) {
        const readThroughMessageId = input.readThroughMessageId
        const projected = yield* databaseEffect(
          'beginGmailStateMutation.validateReadThrough',
          () =>
            tx
              .select({ messageId: mailConversationMessage.messageId })
              .from(mailConversationMessage)
              .where(
                and(
                  eq(mailConversationMessage.workspaceId, input.workspaceId),
                  eq(
                    mailConversationMessage.conversationId,
                    input.conversationId,
                  ),
                  eq(mailConversationMessage.messageId, readThroughMessageId),
                ),
              )
              .limit(1),
        )
        if (projected.length === 0) {
          return yield* new MailRepositoryInvariantError({
            operation: 'beginGmailStateMutation.validateReadThrough',
            message:
              'The read-through message is not projected into the conversation.',
          })
        }
      }
      const inserted = yield* databaseEffect(
        'beginGmailStateMutation.insert',
        () =>
          tx
            .insert(mailProviderStateMutation)
            .values({
              workspaceId: input.workspaceId,
              syncAccountId: input.syncAccountId,
              conversationId: input.conversationId,
              memberId: input.memberId,
              agentId: input.agentId,
              idempotencyKey: input.idempotencyKey,
              providerThreadId: input.providerThreadId,
              addLabelIds: [...input.addLabelIds],
              removeLabelIds: [...input.removeLabelIds],
              readThroughMessageId: input.readThroughMessageId,
              status: 'pending',
            })
            .onConflictDoNothing()
            .returning(),
      )
      const existing = (yield* databaseEffect(
        'beginGmailStateMutation.findExisting',
        () =>
          tx
            .select()
            .from(mailProviderStateMutation)
            .where(
              and(
                eq(mailProviderStateMutation.workspaceId, input.workspaceId),
                eq(
                  mailProviderStateMutation.idempotencyKey,
                  input.idempotencyKey,
                ),
              ),
            )
            .limit(1),
      ))[0]
      const row = inserted[0] ?? existing
      if (row === undefined) {
        const pending = (yield* databaseEffect(
          'beginGmailStateMutation.findPending',
          () =>
            tx
              .select({ id: mailProviderStateMutation.id })
              .from(mailProviderStateMutation)
              .where(
                and(
                  eq(mailProviderStateMutation.workspaceId, input.workspaceId),
                  eq(
                    mailProviderStateMutation.conversationId,
                    input.conversationId,
                  ),
                  eq(mailProviderStateMutation.memberId, input.memberId),
                  eq(mailProviderStateMutation.status, 'pending'),
                ),
              )
              .limit(1),
        ))[0]
        if (pending !== undefined) {
          return yield* new MailProviderStateMutationBusyError({
            workspaceId: input.workspaceId,
            conversationId: input.conversationId,
            pendingMutationId: pending.id,
            operation: 'beginGmailStateMutation.active',
            message:
              'A prior Gmail state change must finish before another can start.',
          })
        }
      }
      if (row === undefined || !sameMutation(row, input)) {
        return yield* new MailRepositoryInvariantError({
          operation: 'beginGmailStateMutation.idempotency',
          message: 'The Gmail state idempotency key belongs to different work.',
        })
      }
      return yield* decodeRow(
        GmailStateMutation,
        mutationValue(row),
        'beginGmailStateMutation.decode',
      )
    }),
  )
})

/** Finds a previously authorized mutation for post-provider recovery. */
export const findGmailStateMutation = Effect.fn(
  'MailProviderStateMutation.find',
)(function* (
  db: GardenDatabase,
  input: {
    readonly workspaceId: typeof WorkspaceId.Type
    readonly idempotencyKey: string
  },
) {
  const row = (yield* databaseEffect('findGmailStateMutation', () =>
    db
      .select()
      .from(mailProviderStateMutation)
      .where(
        and(
          eq(mailProviderStateMutation.workspaceId, input.workspaceId),
          eq(mailProviderStateMutation.idempotencyKey, input.idempotencyKey),
        ),
      )
      .limit(1),
  ))[0]
  return row === undefined
    ? null
    : yield* decodeRow(
        GmailStateMutation,
        mutationValue(row),
        'findGmailStateMutation.decode',
      )
})

/** Lists authorized unfinished work in creation order for opportunistic replay. */
export const listPendingGmailStateMutations = Effect.fn(
  'MailProviderStateMutation.listPending',
)(function* (
  db: GardenDatabase,
  input: {
    readonly workspaceId: typeof WorkspaceId.Type
    readonly memberId: typeof MemberId.Type
    readonly conversationId?: typeof ConversationId.Type
  },
) {
  const rows = yield* databaseEffect('listPendingGmailStateMutations', () =>
    db
      .select()
      .from(mailProviderStateMutation)
      .where(
        and(
          eq(mailProviderStateMutation.workspaceId, input.workspaceId),
          eq(mailProviderStateMutation.memberId, input.memberId),
          input.conversationId === undefined
            ? undefined
            : eq(
                mailProviderStateMutation.conversationId,
                input.conversationId,
              ),
          eq(mailProviderStateMutation.status, 'pending'),
        ),
      )
      .orderBy(asc(mailProviderStateMutation.createdAt)),
  )
  return yield* Effect.forEach(rows, (row) =>
    decodeRow(
      GmailStateMutation,
      mutationValue(row),
      'listPendingGmailStateMutations.decode',
    ),
  )
})

/** Marks a definitive provider rejection terminal so it cannot block forever. */
export const failGmailStateMutation = Effect.fn(
  'MailProviderStateMutation.fail',
)(function* (
  db: GardenDatabase,
  input: {
    readonly workspaceId: typeof WorkspaceId.Type
    readonly mutationId: string
    readonly failureCode: string
  },
) {
  const completedAt = new Date()
  const rows = yield* databaseEffect('failGmailStateMutation', () =>
    db
      .update(mailProviderStateMutation)
      .set({
        status: 'failed',
        failureCode: input.failureCode,
        completedAt,
        updatedAt: completedAt,
      })
      .where(
        and(
          eq(mailProviderStateMutation.workspaceId, input.workspaceId),
          eq(mailProviderStateMutation.id, input.mutationId),
          eq(mailProviderStateMutation.status, 'pending'),
        ),
      )
      .returning(),
  )
  const row = rows[0]
  return row === undefined
    ? null
    : yield* decodeRow(
        GmailStateMutation,
        mutationValue(row),
        'failGmailStateMutation.decode',
      )
})

/** Applies label semantics without overwriting unrelated member-owned state. */
export const projectGmailStateMutation = (input: {
  readonly mutation: Pick<
    GmailStateMutation,
    'addLabelIds' | 'removeLabelIds' | 'readThroughMessageId' | 'createdAt'
  >
  readonly current: ConversationActorState | null
}): ConversationActorState => {
  const added = new Set(input.mutation.addLabelIds)
  const removed = new Set(input.mutation.removeLabelIds)
  const read = removed.has('UNREAD') ? true : added.has('UNREAD') ? false : null
  return {
    lastReadMessageId:
      read === true
        ? input.mutation.readThroughMessageId
        : read === false
          ? null
          : (input.current?.lastReadMessageId ?? null),
    readAt:
      read === true
        ? input.mutation.createdAt
        : read === false
          ? null
          : (input.current?.readAt ?? null),
    archivedAt: removed.has('INBOX')
      ? input.mutation.createdAt
      : added.has('INBOX')
        ? null
        : (input.current?.archivedAt ?? null),
    mutedAt: input.current?.mutedAt ?? null,
    pinned: added.has('STARRED')
      ? true
      : removed.has('STARRED')
        ? false
        : (input.current?.pinned ?? false),
  }
}

/**
 * Atomically projects a provider-confirmed mutation and closes its durable
 * intent. Re-entry after completion returns the persisted state unchanged.
 */
export const completeGmailStateMutation = Effect.fn(
  'MailProviderStateMutation.complete',
)(function* (
  db: GardenDatabase,
  input: {
    readonly workspaceId: typeof WorkspaceId.Type
    readonly mutationId: string
  },
) {
  return yield* inTransaction(db, 'completeGmailStateMutation', (tx) =>
    Effect.gen(function* () {
      const mutation = (yield* databaseEffect(
        'completeGmailStateMutation.lock',
        () =>
          tx
            .select()
            .from(mailProviderStateMutation)
            .where(
              and(
                eq(mailProviderStateMutation.workspaceId, input.workspaceId),
                eq(mailProviderStateMutation.id, input.mutationId),
              ),
            )
            .limit(1)
            .for('update'),
      ))[0]
      if (mutation === undefined) {
        return yield* new MailRepositoryNotFoundError({
          entity: 'mailProviderStateMutation',
          id: input.mutationId,
          operation: 'completeGmailStateMutation.lock',
          message: 'The Gmail state mutation does not exist.',
        })
      }
      const current = (yield* databaseEffect(
        'completeGmailStateMutation.findState',
        () =>
          tx
            .select()
            .from(mailConversationState)
            .where(
              and(
                eq(
                  mailConversationState.conversationId,
                  mutation.conversationId,
                ),
                eq(mailConversationState.actorType, 'member'),
                eq(mailConversationState.memberId, mutation.memberId),
              ),
            )
            .limit(1),
      ))[0]
      if (mutation.status === 'completed' && current !== undefined) {
        return yield* decodeRow(
          ConversationActorState,
          {
            lastReadMessageId: current.lastReadMessageId,
            readAt: timestamp(current.readAt),
            archivedAt: timestamp(current.archivedAt),
            mutedAt: timestamp(current.mutedAt),
            pinned: current.pinned,
          },
          'completeGmailStateMutation.decodeCompleted',
        )
      }
      const decodedMutation = yield* decodeRow(
        GmailStateMutation,
        mutationValue(mutation),
        'completeGmailStateMutation.decodeMutation',
      )
      const currentState =
        current === undefined
          ? null
          : yield* decodeRow(
              ConversationActorState,
              {
                lastReadMessageId: current.lastReadMessageId,
                readAt: timestamp(current.readAt),
                archivedAt: timestamp(current.archivedAt),
                mutedAt: timestamp(current.mutedAt),
                pinned: current.pinned,
              },
              'completeGmailStateMutation.decodeCurrent',
            )
      const projected = projectGmailStateMutation({
        mutation: decodedMutation,
        current: currentState,
      })
      const values = {
        workspaceId: mutation.workspaceId,
        conversationId: mutation.conversationId,
        actorType: 'member' as const,
        memberId: mutation.memberId,
        agentId: null,
        lastReadMessageId: projected.lastReadMessageId,
        readAt: projected.readAt === null ? null : new Date(projected.readAt),
        archivedAt:
          projected.archivedAt === null ? null : new Date(projected.archivedAt),
        mutedAt:
          projected.mutedAt === null ? null : new Date(projected.mutedAt),
        pinned: projected.pinned,
        updatedAt: new Date(),
      }
      if (current === undefined) {
        yield* databaseEffect('completeGmailStateMutation.insertState', () =>
          tx.insert(mailConversationState).values(values),
        )
      } else {
        yield* databaseEffect('completeGmailStateMutation.updateState', () =>
          tx
            .update(mailConversationState)
            .set(values)
            .where(eq(mailConversationState.id, current.id)),
        )
      }
      const completedAt = new Date()
      yield* databaseEffect('completeGmailStateMutation.finish', () =>
        tx
          .update(mailProviderStateMutation)
          .set({
            status: 'completed',
            completedAt,
            updatedAt: completedAt,
          })
          .where(eq(mailProviderStateMutation.id, mutation.id)),
      )
      return projected
    }),
  )
})
