import type { GardenDatabase } from '@garden/db'
import { agent, mailMailboxAccess, mailSyncAccount } from '@garden/db/schema'
import {
  completeGmailStateMutation,
  failGmailStateMutation,
  listPendingGmailStateMutations,
  type ConversationActorState,
  type GmailStateMutation,
} from '@garden/server/mail'
import { and, eq, inArray, ne } from 'drizzle-orm'
import { Effect, Schema } from 'effect'
import {
  gmailPersonalConnectionRef,
  withExecutorGmailClient,
} from './executor-engine/gmail-mail-import-plugin'
import { executorProgram } from './executor-runtime'
import { MAIL_EXECUTOR_ACTIVE_SYNC_STATUSES } from './executor-engine/mail-toolkit'

/** Authorized reconciliation cannot reach Gmail or its durable projection. */
export class GmailStateReconciliationError extends Schema.TaggedErrorClass<GmailStateReconciliationError>()(
  'GmailStateReconciliationError',
  {
    operation: Schema.String,
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

/** Provider failures that cannot succeed by replaying unchanged credentials/input. */
export const definitiveGmailMutationFailureCode = (
  cause: unknown,
): string | null => {
  if (cause === null || typeof cause !== 'object') return null
  if (Reflect.get(cause, '_tag') !== 'GmailApiError') return null
  const reason = Reflect.get(cause, 'reason')
  if (
    reason === 'unauthorized' ||
    reason === 'forbidden' ||
    reason === 'not_found'
  ) {
    return reason
  }
  if (reason !== 'rejected') return null
  const statusCode = Reflect.get(cause, 'statusCode')
  return typeof statusCode === 'number' &&
    statusCode >= 400 &&
    statusCode < 500 &&
    statusCode !== 408 &&
    statusCode !== 429
    ? 'rejected'
    : null
}

/**
 * Replays one already-authorized Gmail mutation and atomically closes its
 * local intent. Gmail label add/remove is idempotent, so an unknown outcome
 * after a crash is safe to execute again.
 */
export const reconcileGmailStateMutation = Effect.fn(
  'GardenMail.reconcileGmailStateMutation',
)(function* (input: {
  readonly db: GardenDatabase
  readonly userId: string
  readonly mutation: GmailStateMutation
}): Effect.fn.Return<ConversationActorState, GmailStateReconciliationError> {
  if (input.mutation.status === 'completed') {
    return yield* completeGmailStateMutation(input.db, {
      workspaceId: input.mutation.workspaceId,
      mutationId: input.mutation.id,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new GmailStateReconciliationError({
            operation: 'readCompletedProjection',
            message: 'Garden could not read the completed Gmail state.',
            cause,
          }),
      ),
    )
  }
  if (input.mutation.status === 'failed') {
    return yield* new GmailStateReconciliationError({
      operation: 'providerMutationFailed',
      message: 'Gmail permanently rejected this retained state change.',
    })
  }
  const account = (yield* Effect.tryPromise({
    try: () =>
      input.db
        .select({
          userId: mailSyncAccount.userId,
          mailboxId: mailSyncAccount.mailboxId,
          provider: mailSyncAccount.provider,
          executorIntegration: mailSyncAccount.executorIntegration,
          executorConnectionName: mailSyncAccount.executorConnectionName,
          status: mailSyncAccount.status,
        })
        .from(mailSyncAccount)
        .where(
          and(
            eq(mailSyncAccount.workspaceId, input.mutation.workspaceId),
            eq(mailSyncAccount.id, input.mutation.syncAccountId),
            inArray(mailSyncAccount.status, MAIL_EXECUTOR_ACTIVE_SYNC_STATUSES),
          ),
        )
        .limit(1),
    catch: (cause) =>
      new GmailStateReconciliationError({
        operation: 'resolveAccount',
        message: 'Garden could not resolve the connected Gmail account.',
        cause,
      }),
  }))[0]
  if (
    account === undefined ||
    account.userId !== input.userId ||
    account.provider !== 'gmail' ||
    account.executorIntegration !== 'google_gmail'
  ) {
    return yield* new GmailStateReconciliationError({
      operation: 'authorizeAccount',
      message: 'The connected Gmail account no longer authorizes this action.',
    })
  }
  const access = yield* Effect.tryPromise({
    try: async () => {
      const [memberAccess, agentAccess] = await Promise.all([
        input.db
          .select({ id: mailMailboxAccess.id })
          .from(mailMailboxAccess)
          .where(
            and(
              eq(mailMailboxAccess.workspaceId, input.mutation.workspaceId),
              eq(mailMailboxAccess.mailboxId, account.mailboxId),
              eq(mailMailboxAccess.actorType, 'member'),
              eq(mailMailboxAccess.memberId, input.mutation.memberId),
              ne(mailMailboxAccess.accessLevel, 'viewer'),
            ),
          )
          .limit(1),
        input.mutation.agentId === null
          ? Promise.resolve([{ id: 'member-action' }])
          : input.db
              .select({ id: mailMailboxAccess.id })
              .from(mailMailboxAccess)
              .innerJoin(agent, eq(agent.id, mailMailboxAccess.agentId))
              .where(
                and(
                  eq(mailMailboxAccess.workspaceId, input.mutation.workspaceId),
                  eq(mailMailboxAccess.mailboxId, account.mailboxId),
                  eq(mailMailboxAccess.actorType, 'agent'),
                  eq(mailMailboxAccess.agentId, input.mutation.agentId),
                  ne(mailMailboxAccess.accessLevel, 'viewer'),
                  eq(agent.workspaceId, input.mutation.workspaceId),
                  eq(agent.status, 'active'),
                ),
              )
              .limit(1),
      ])
      return memberAccess.length > 0 && agentAccess.length > 0
    },
    catch: (cause) =>
      new GmailStateReconciliationError({
        operation: 'revalidateMailboxScope',
        message: 'Garden could not revalidate the retained Gmail action.',
        cause,
      }),
  })
  if (!access) {
    return yield* new GmailStateReconciliationError({
      operation: 'authorizeRetainedMutation',
      message: 'The retained Gmail action is no longer authorized.',
    })
  }
  yield* executorProgram(
    { tenant: input.mutation.workspaceId, subject: input.userId },
    (executor) =>
      withExecutorGmailClient(
        executor.gmailMailImport,
        gmailPersonalConnectionRef(account.executorConnectionName),
        (gmail) =>
          gmail.modifyThread({
            threadId: input.mutation.providerThreadId,
            addLabelIds: [...input.mutation.addLabelIds],
            removeLabelIds: [...input.mutation.removeLabelIds],
          }),
      ),
  ).pipe(
    Effect.catch((cause) => {
      const failureCode = definitiveGmailMutationFailureCode(cause)
      const failure = new GmailStateReconciliationError({
        operation: 'applyProviderMutation',
        message:
          failureCode === null
            ? 'Gmail could not apply the mail state change yet.'
            : 'Gmail permanently rejected the mail state change.',
        cause,
      })
      return failureCode === null
        ? Effect.fail(failure)
        : failGmailStateMutation(input.db, {
            workspaceId: input.mutation.workspaceId,
            mutationId: input.mutation.id,
            failureCode,
          }).pipe(
            Effect.mapError(
              (persistCause) =>
                new GmailStateReconciliationError({
                  operation: 'recordProviderRejection',
                  message:
                    'Gmail rejected the action and Garden could not close it.',
                  cause: persistCause,
                }),
            ),
            Effect.andThen(Effect.fail(failure)),
          )
    }),
  )
  return yield* completeGmailStateMutation(input.db, {
    workspaceId: input.mutation.workspaceId,
    mutationId: input.mutation.id,
  }).pipe(
    Effect.mapError(
      (cause) =>
        new GmailStateReconciliationError({
          operation: 'completeProjection',
          message:
            'Gmail changed, but Garden retained the action for reconciliation.',
          cause,
        }),
    ),
  )
})

/** Executes retained mutations serially so provider and projection order match. */
export const reconcileGmailStateMutationSequence = <E, R>(
  mutations: ReadonlyArray<GmailStateMutation>,
  reconcile: (mutation: GmailStateMutation) => Effect.Effect<unknown, E, R>,
): Effect.Effect<void, E, R> =>
  Effect.forEach(mutations, reconcile, { concurrency: 1, discard: true })

/**
 * Replays retained provider mutations before accepting another member action.
 * This keeps causal order after a transient projection failure without an
 * in-memory retry queue; the durable rows remain available across isolates.
 */
export const reconcilePendingGmailStateMutations = Effect.fn(
  'GardenMail.reconcilePendingGmailStateMutations',
)(function* (input: {
  readonly db: GardenDatabase
  readonly workspaceId: GmailStateMutation['workspaceId']
  readonly memberId: GmailStateMutation['memberId']
  readonly conversationId?: GmailStateMutation['conversationId']
  readonly userId: string
}) {
  const pending = yield* listPendingGmailStateMutations(input.db, {
    workspaceId: input.workspaceId,
    memberId: input.memberId,
    conversationId: input.conversationId,
  }).pipe(
    Effect.mapError(
      (cause) =>
        new GmailStateReconciliationError({
          operation: 'listPending',
          message: 'Garden could not inspect pending Gmail state changes.',
          cause,
        }),
    ),
  )
  yield* reconcileGmailStateMutationSequence(pending, (mutation) =>
    reconcileGmailStateMutation({
      db: input.db,
      userId: input.userId,
      mutation,
    }),
  )
})
