import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { gardenMailExecutorToolkitSlug } from '@garden/core/mail'
import {
  awaitApprovalSignalBeforeDeadline,
  browserApprovalOutcomeWaitMs,
  PAUSED_APPROVAL_TIMEOUT_MS,
} from '@executor-js/host-mcp/tool-server'
import {
  approvedProviderMutationCompleted,
  resolveExecutorApprovalAgentId,
} from './mail-executor-approval'

describe('mail Executor approval authority', () => {
  it('binds the decision to the agent encoded by the paused session resource', async () => {
    const resource = {
      kind: 'toolkit',
      slug: await gardenMailExecutorToolkitSlug({
        workspaceId: 'workspace-1',
        userId: 'user-1',
        agentId: 'agent-2',
        connectionNames: ['gmail-personal'],
        writableConnectionNames: ['gmail-personal'],
      }),
    }

    await expect(
      resolveExecutorApprovalAgentId({
        resource,
        workspaceId: 'workspace-1',
        userId: 'user-1',
        candidates: [
          {
            agentId: 'agent-1',
            connectionNames: ['gmail-personal'],
            writableConnectionNames: ['gmail-personal'],
          },
          {
            agentId: 'agent-2',
            connectionNames: ['gmail-personal'],
            writableConnectionNames: ['gmail-personal'],
          },
        ],
      }),
    ).resolves.toBe('agent-2')
  })

  it('rejects default, foreign-user, and inaccessible toolkit resources', async () => {
    const resource = {
      kind: 'toolkit',
      slug: await gardenMailExecutorToolkitSlug({
        workspaceId: 'workspace-1',
        userId: 'user-1',
        agentId: 'agent-2',
        connectionNames: ['gmail-personal'],
        writableConnectionNames: ['gmail-personal'],
      }),
    }

    await expect(
      resolveExecutorApprovalAgentId({
        resource: { kind: 'default' },
        workspaceId: 'workspace-1',
        userId: 'user-1',
        candidates: [
          {
            agentId: 'agent-2',
            connectionNames: ['gmail-personal'],
            writableConnectionNames: ['gmail-personal'],
          },
        ],
      }),
    ).resolves.toBeNull()
    await expect(
      resolveExecutorApprovalAgentId({
        resource,
        workspaceId: 'workspace-1',
        userId: 'another-user',
        candidates: [
          {
            agentId: 'agent-2',
            connectionNames: ['gmail-personal'],
            writableConnectionNames: ['gmail-personal'],
          },
        ],
      }),
    ).resolves.toBeNull()
    await expect(
      resolveExecutorApprovalAgentId({
        resource,
        workspaceId: 'workspace-1',
        userId: 'user-1',
        candidates: [
          {
            agentId: 'agent-1',
            connectionNames: ['gmail-personal'],
            writableConnectionNames: ['gmail-personal'],
          },
        ],
      }),
    ).resolves.toBeNull()
    await expect(
      resolveExecutorApprovalAgentId({
        resource,
        workspaceId: 'workspace-1',
        userId: 'user-1',
        candidates: [
          {
            agentId: 'agent-2',
            connectionNames: ['gmail-personal'],
            writableConnectionNames: [],
          },
        ],
      }),
    ).resolves.toBeNull()
  })
})

describe('approved Gmail thread reconciliation', () => {
  it('reconciles only a completed successful provider outcome', () => {
    expect(
      approvedProviderMutationCompleted({
        status: 'ok',
        executionStatus: 'completed',
        structured: { executionOutcome: 'completed' },
      }),
    ).toBe(true)
    expect(
      approvedProviderMutationCompleted({
        status: 'ok',
        executionStatus: 'paused',
        structured: { executionOutcome: 'paused' },
      }),
    ).toBe(false)
    expect(
      approvedProviderMutationCompleted({
        status: 'ok',
        executionStatus: 'completed',
        isError: true,
        structured: { executionOutcome: 'completed' },
      }),
    ).toBe(false)
    expect(
      approvedProviderMutationCompleted({
        status: 'not_found',
      }),
    ).toBe(false)
  })
})

describe('Executor approval outcome lease', () => {
  it('uses the existing execution deadline without inventing another timeout', () => {
    expect(
      browserApprovalOutcomeWaitMs(
        { expiresAt: '2026-08-13T10:04:00.000Z', ttlMs: 240_000 },
        Date.parse('2026-08-13T10:01:00.000Z'),
      ),
    ).toBe(180_000)
    expect(
      browserApprovalOutcomeWaitMs(
        { expiresAt: '2026-08-13T10:00:00.000Z', ttlMs: 240_000 },
        Date.parse('2026-08-13T10:01:00.000Z'),
      ),
    ).toBe(0)
    expect(browserApprovalOutcomeWaitMs(undefined, 0)).toBe(
      PAUSED_APPROVAL_TIMEOUT_MS,
    )
  })

  it('expires a hung or missing exact invocation result at that deadline', async () => {
    await expect(
      Effect.runPromise(
        awaitApprovalSignalBeforeDeadline(
          Effect.never,
          { expiresAt: '2026-08-13T10:00:00.000Z', ttlMs: 240_000 },
          { status: 'not_found' as const },
          Date.parse('2026-08-13T10:01:00.000Z'),
        ),
      ),
    ).resolves.toEqual({ status: 'not_found' })
  })
})
