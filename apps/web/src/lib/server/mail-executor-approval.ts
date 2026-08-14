import { and, eq, inArray } from 'drizzle-orm'
import { Effect, Schema } from 'effect'
import type { ResumeResponse } from '@executor-js/execution/core'
import { mcpExecutionOwnerDirectoryFromNamespace } from '@executor-js/cloudflare/mcp/execution-owner-directory'
import { mcpSessionStub } from '@executor-js/cloudflare/mcp/session-stub'
import {
  AgentId,
  ConversationId,
  gardenMailExecutorToolkitSlug,
  intersectMailExecutorAccess,
  mailExecutorConnectionAuthority,
  MailboxAccessLevel,
  MailSyncAccountId,
  WorkspaceId,
} from '@garden/core/mail'
import * as schema from '@garden/db/schema'
import {
  beginGmailStateMutation,
  completeGmailStateMutation,
  failGmailStateMutation,
  findGmailStateMutation,
  GmailStateLabel,
  MailRepository,
  makeMailRepositoryLayer,
} from '@garden/server/mail'
import type { AppRequestContext } from './context'
import { requireMailMemberAuthority } from './mail-authority'
import {
  reconcileGmailStateMutation,
  reconcilePendingGmailStateMutations,
} from './gmail-state-reconciliation'
import {
  gardenMailApprovalTarget,
  gardenMailThreadMutation,
  MAIL_EXECUTOR_ACTIVE_SYNC_STATUSES,
} from './executor-engine/mail-toolkit'

export const MailExecutorApprovalInput = Schema.Struct({
  workspaceId: WorkspaceId,
  executionId: Schema.String,
  action: Schema.Literals(['accept', 'decline']),
})
export interface MailExecutorApprovalInput extends Schema.Schema.Type<
  typeof MailExecutorApprovalInput
> {}

export type MailExecutorApprovalResult = {
  readonly status: 'approved' | 'declined' | 'expired'
}

/** Mail approval could not be authorized or delivered to Executor. */
export class MailExecutorApprovalError extends Schema.TaggedErrorClass<MailExecutorApprovalError>()(
  'MailExecutorApprovalError',
  {
    operation: Schema.String,
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

/** Reads the provider address from Executor's public paused-interaction shape. */
const pausedProviderAddress = (
  structured: Record<string, unknown>,
): unknown => {
  const interaction = structured.interaction
  return interaction && typeof interaction === 'object'
    ? Reflect.get(interaction, 'address')
    : undefined
}

/** Reads immutable provider arguments from Executor's paused interaction. */
const pausedProviderArgs = (structured: Record<string, unknown>): unknown => {
  const interaction = structured.interaction
  return interaction && typeof interaction === 'object'
    ? Reflect.get(interaction, 'args')
    : undefined
}

/** True only after the exact approved provider invocation succeeded. */
export const approvedProviderMutationCompleted = (input: {
  readonly status: string
  readonly executionStatus?: string
  readonly isError?: boolean
  readonly structured?: Record<string, unknown>
}): boolean =>
  input.status === 'ok' &&
  input.isError !== true &&
  input.executionStatus === 'completed' &&
  input.structured?.executionOutcome === 'completed'

/**
 * Matches the immutable Executor toolkit resource to one server-resolved
 * active agent. Approval requests used to accept an unrelated browser agent
 * id; the paused session is now the only source of agent authority.
 */
export const resolveExecutorApprovalAgentId = async (input: {
  readonly resource: { readonly kind: string; readonly slug?: string }
  readonly workspaceId: string
  readonly userId: string
  readonly candidates: ReadonlyArray<{
    readonly agentId: string
    readonly connectionNames: readonly string[]
    readonly writableConnectionNames: readonly string[]
  }>
}): Promise<string | null> => {
  if (input.resource.kind !== 'toolkit' || !input.resource.slug) return null
  const candidates = await Promise.all(
    input.candidates.map(async (candidate) => ({
      agentId: candidate.agentId,
      toolkitSlug: await gardenMailExecutorToolkitSlug({
        workspaceId: input.workspaceId,
        userId: input.userId,
        agentId: candidate.agentId,
        connectionNames: candidate.connectionNames,
        writableConnectionNames: candidate.writableConnectionNames,
      }),
    })),
  )
  return (
    candidates.find(
      (candidate) => candidate.toolkitSlug === input.resource.slug,
    )?.agentId ?? null
  )
}

/**
 * Revalidates the exact paused Gmail connection and session-bound agent against
 * current member∩agent mailbox authority, then records one human decision in
 * Executor's owning DO. The browser supplies only an opaque execution id; its
 * session route, toolkit resource, and provider address come from trusted DO
 * state.
 */
export const resolveMailExecutorApproval = Effect.fn(
  'GardenMail.resolveExecutorApproval',
)(function* (
  context: AppRequestContext,
  input: MailExecutorApprovalInput,
): Effect.fn.Return<MailExecutorApprovalResult, MailExecutorApprovalError> {
  const authority = yield* requireMailMemberAuthority(
    context,
    input.workspaceId,
  ).pipe(
    Effect.mapError(
      (cause) =>
        new MailExecutorApprovalError({
          operation: 'authorizeMember',
          message: 'Mail action approval is not available.',
          cause,
        }),
    ),
  )
  const identity = {
    accountId: authority.userId,
    organizationId: input.workspaceId,
  }
  const ownerDirectory = mcpExecutionOwnerDirectoryFromNamespace(
    context.env.EXECUTOR_MCP_EXECUTION_OWNER,
  )
  if (ownerDirectory === null) {
    return yield* new MailExecutorApprovalError({
      operation: 'resolveOwnerDirectory',
      message: 'Mail action approval is not available.',
    })
  }
  const owner = yield* ownerDirectory.get(input.executionId).pipe(
    Effect.mapError(
      (cause) =>
        new MailExecutorApprovalError({
          operation: 'resolveExecutionOwner',
          message: 'Mail action approval is not available.',
          cause,
        }),
    ),
  )
  if (
    owner === null ||
    owner.accountId !== identity.accountId ||
    owner.organizationId !== identity.organizationId
  ) {
    return { status: 'expired' }
  }

  const session = mcpSessionStub(
    context.env.EXECUTOR_MCP_SESSION,
    owner.owner.sessionId,
  )
  const mutationKey = `executor:${input.executionId}`
  const paused = yield* Effect.tryPromise({
    try: () =>
      session.getPausedExecutionForApproval(input.executionId, identity),
    catch: (cause) =>
      new MailExecutorApprovalError({
        operation: 'readPausedExecution',
        message: 'Mail action approval is not available.',
        cause,
      }),
  })
  if (paused.status !== 'ok') {
    const retained = yield* findGmailStateMutation(authority.db, {
      workspaceId: input.workspaceId,
      idempotencyKey: mutationKey,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new MailExecutorApprovalError({
            operation: 'findRetainedMutation',
            message: 'Mail action approval is not available.',
            cause,
          }),
      ),
    )
    if (
      retained === null ||
      input.action !== 'accept' ||
      authority.actor._tag !== 'Member' ||
      retained.memberId !== authority.actor.memberId
    ) {
      return { status: 'expired' }
    }
    yield* reconcileGmailStateMutation({
      db: authority.db,
      userId: authority.userId,
      mutation: retained,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new MailExecutorApprovalError({
            operation: 'replayRetainedMutation',
            message:
              'Gmail changed, but Garden could not refresh the inbox yet.',
            cause,
          }),
      ),
    )
    return { status: 'approved' }
  }
  const target = gardenMailApprovalTarget(
    pausedProviderAddress(paused.structured),
  )
  const mutation = gardenMailThreadMutation(
    pausedProviderArgs(paused.structured),
  )
  if (target === null || mutation === null) {
    return yield* new MailExecutorApprovalError({
      operation: 'validatePausedAction',
      message: 'This mail action cannot be approved.',
    })
  }

  const scope = yield* Effect.tryPromise({
    try: async () => {
      const [account] = await authority.db
        .select({
          id: schema.mailSyncAccount.id,
          mailboxId: schema.mailSyncAccount.mailboxId,
        })
        .from(schema.mailSyncAccount)
        .where(
          and(
            eq(schema.mailSyncAccount.workspaceId, input.workspaceId),
            eq(schema.mailSyncAccount.userId, authority.userId),
            eq(schema.mailSyncAccount.provider, 'gmail'),
            eq(schema.mailSyncAccount.executorIntegration, 'google_gmail'),
            eq(
              schema.mailSyncAccount.executorConnectionName,
              target.connectionName,
            ),
            inArray(
              schema.mailSyncAccount.status,
              MAIL_EXECUTOR_ACTIVE_SYNC_STATUSES,
            ),
          ),
        )
        .limit(1)
      if (account === undefined) return null
      const [conversation] = await authority.db
        .select({ id: schema.mailConversation.id })
        .from(schema.mailConversation)
        .where(
          and(
            eq(schema.mailConversation.workspaceId, input.workspaceId),
            eq(schema.mailConversation.mailboxId, account.mailboxId),
            eq(
              schema.mailConversation.threadKey,
              `gmail:${account.id}:${mutation.threadId}`,
            ),
          ),
        )
        .limit(1)
      if (conversation === undefined) return null
      const [memberAccessRows, agentAccessRows, syncAccounts] =
        await Promise.all([
          authority.db
            .select({
              mailboxId: schema.mailMailboxAccess.mailboxId,
              accessLevel: schema.mailMailboxAccess.accessLevel,
            })
            .from(schema.mailMailboxAccess)
            .where(
              and(
                eq(schema.mailMailboxAccess.workspaceId, input.workspaceId),
                eq(schema.mailMailboxAccess.actorType, 'member'),
                eq(schema.mailMailboxAccess.memberId, authority.actor.memberId),
              ),
            ),
          authority.db
            .select({
              agentId: schema.mailMailboxAccess.agentId,
              mailboxId: schema.mailMailboxAccess.mailboxId,
              accessLevel: schema.mailMailboxAccess.accessLevel,
            })
            .from(schema.mailMailboxAccess)
            .innerJoin(
              schema.agent,
              eq(schema.agent.id, schema.mailMailboxAccess.agentId),
            )
            .where(
              and(
                eq(schema.mailMailboxAccess.workspaceId, input.workspaceId),
                eq(schema.mailMailboxAccess.actorType, 'agent'),
                eq(schema.agent.workspaceId, input.workspaceId),
                eq(schema.agent.status, 'active'),
              ),
            ),
          authority.db
            .select({
              mailboxId: schema.mailSyncAccount.mailboxId,
              connectionName: schema.mailSyncAccount.executorConnectionName,
            })
            .from(schema.mailSyncAccount)
            .where(
              and(
                eq(schema.mailSyncAccount.workspaceId, input.workspaceId),
                eq(schema.mailSyncAccount.userId, authority.userId),
                eq(schema.mailSyncAccount.provider, 'gmail'),
                eq(schema.mailSyncAccount.executorIntegration, 'google_gmail'),
                inArray(
                  schema.mailSyncAccount.status,
                  MAIL_EXECUTOR_ACTIVE_SYNC_STATUSES,
                ),
              ),
            ),
        ])
      const decodeAccess = (access: {
        readonly mailboxId: string
        readonly accessLevel: unknown
      }) => ({
        mailboxId: access.mailboxId,
        accessLevel: Schema.decodeUnknownSync(MailboxAccessLevel)(
          access.accessLevel,
        ),
      })
      const memberAccess = memberAccessRows.map(decodeAccess)
      const targetMemberAccess = memberAccess.find(
        (access) => access.mailboxId === account.mailboxId,
      )
      if (!targetMemberAccess || targetMemberAccess.accessLevel === 'viewer') {
        return null
      }
      const candidateAgentIds = [
        ...new Set(
          agentAccessRows.flatMap((access) =>
            access.mailboxId === account.mailboxId &&
            access.accessLevel !== 'viewer' &&
            access.agentId !== null
              ? [access.agentId]
              : [],
          ),
        ),
      ]
      const candidates = candidateAgentIds.map((agentId) => {
        const effectiveAccess = intersectMailExecutorAccess(
          memberAccess,
          agentAccessRows.flatMap((access) =>
            access.agentId === agentId ? [decodeAccess(access)] : [],
          ),
        )
        return {
          agentId,
          ...mailExecutorConnectionAuthority(effectiveAccess, syncAccounts),
        }
      })
      const agentId = await resolveExecutorApprovalAgentId({
        resource: paused.resource,
        workspaceId: input.workspaceId,
        userId: authority.userId,
        candidates,
      })
      return agentId === null ? null : { account, agentId, conversation }
    },
    catch: (cause) =>
      new MailExecutorApprovalError({
        operation: 'revalidateMailboxScope',
        message: 'Mail action approval is not available.',
        cause,
      }),
  })
  if (scope === null) {
    return yield* new MailExecutorApprovalError({
      operation: 'authorizePausedAction',
      message: 'This mail action is no longer authorized.',
    })
  }

  const retainedMutation =
    input.action === 'accept'
      ? yield* Effect.gen(function* () {
          if (authority.actor._tag !== 'Member') {
            return yield* new MailExecutorApprovalError({
              operation: 'authorizeMutationActor',
              message: 'Only workspace members can approve inbox changes.',
            })
          }
          const repository = yield* MailRepository
          const conversationId = yield* Schema.decodeUnknownEffect(
            ConversationId,
          )(scope.conversation.id)
          yield* reconcilePendingGmailStateMutations({
            db: authority.db,
            workspaceId: input.workspaceId,
            memberId: authority.actor.memberId,
            conversationId,
            userId: authority.userId,
          })
          const detail = yield* repository.getConversation({
            workspaceId: input.workspaceId,
            actor: authority.actor,
            conversationId,
          })
          const addLabelIds = yield* Schema.decodeUnknownEffect(
            Schema.Array(GmailStateLabel),
          )([...mutation.addLabelIds])
          const removeLabelIds = yield* Schema.decodeUnknownEffect(
            Schema.Array(GmailStateLabel),
          )([...mutation.removeLabelIds])
          return yield* beginGmailStateMutation(authority.db, {
            workspaceId: input.workspaceId,
            syncAccountId: yield* Schema.decodeUnknownEffect(MailSyncAccountId)(
              scope.account.id,
            ),
            conversationId,
            memberId: authority.actor.memberId,
            agentId: yield* Schema.decodeUnknownEffect(AgentId)(scope.agentId),
            idempotencyKey: mutationKey,
            providerThreadId: mutation.threadId,
            addLabelIds,
            removeLabelIds,
            readThroughMessageId: detail.messages.at(-1)?.id ?? null,
          })
        }).pipe(
          Effect.provide(makeMailRepositoryLayer(authority.db)),
          Effect.mapError((cause) =>
            cause instanceof MailExecutorApprovalError
              ? cause
              : new MailExecutorApprovalError({
                  operation: 'retainApprovedMutation',
                  message: 'Mail action approval could not be recorded.',
                  cause,
                }),
          ),
        )
      : null

  const response: ResumeResponse = { action: input.action }
  const resumed = yield* Effect.tryPromise({
    try: () =>
      session.resumeExecutionForApproval(input.executionId, identity, response),
    catch: (cause) =>
      new MailExecutorApprovalError({
        operation: 'resolvePausedExecution',
        message: 'Mail action approval could not be completed.',
        cause,
      }),
  })
  if (resumed.status !== 'ok') return { status: 'expired' }
  if (
    resumed.structured?.status === 'denied' ||
    resumed.structured?.status === 'canceled'
  ) {
    if (retainedMutation !== null) {
      yield* failGmailStateMutation(authority.db, {
        workspaceId: input.workspaceId,
        mutationId: retainedMutation.id,
        failureCode: `executor_${resumed.structured.status}`,
      }).pipe(
        Effect.mapError(
          (cause) =>
            new MailExecutorApprovalError({
              operation: 'closeRejectedMutation',
              message: 'Garden could not close the rejected mail action.',
              cause,
            }),
        ),
      )
    }
    return { status: 'declined' }
  }
  if (!approvedProviderMutationCompleted(resumed)) {
    return yield* new MailExecutorApprovalError({
      operation: 'executeApprovedAction',
      message: 'Gmail could not complete the approved mail action.',
    })
  }
  if (retainedMutation !== null) {
    yield* completeGmailStateMutation(authority.db, {
      workspaceId: input.workspaceId,
      mutationId: retainedMutation.id,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new MailExecutorApprovalError({
            operation: 'reconcileCanonicalState',
            message:
              'Gmail changed, but Garden retained the action for reconciliation.',
            cause,
          }),
      ),
    )
  }
  return { status: 'approved' }
})
