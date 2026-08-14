/// <reference types="@cloudflare/workers-types" />

import { MailSyncAccountId, ProviderObjectId, UserId } from '@garden/core/mail'
import { describe, expect, it } from '@effect/vitest'
import { Effect, Ref } from 'effect'
import { GmailApiError } from './gmail-client.ts'
import {
  GmailOutboundGateway,
  gmailRawBase64Url,
  sendStagedGmailDraft,
  stageGmailDraft,
} from './gmail-transport.ts'
import type { OutboundMail } from './model.ts'
import { MailTransportSendError } from './transport.ts'

const outbound: OutboundMail = {
  from: { address: 'person@gmail.com', name: 'Person' },
  to: [{ address: 'investor@example.com' }],
  cc: [],
  bcc: [],
  subject: 'Re: Investor update',
  text: 'Approved response.',
  html: '<p>Approved response.</p>',
  headers: {
    'Message-ID': '<draft-1@gmail.com>',
    'In-Reply-To': '<original@example.com>',
    References: '<older@example.com> <original@example.com>',
  },
  attachments: [],
}

const account = {
  syncAccountId: MailSyncAccountId.make('40000000-0000-4000-8000-000000000001'),
  userId: UserId.make('40000000-0000-4000-8000-000000000002'),
  executorIntegration: 'google_gmail',
  executorConnectionName: 'person@gmail.com',
}

const decodeBase64Url = (value: string): string => {
  const base64 = value.replace(/-/g, '+').replace(/_/g, '/')
  const padded = base64.padEnd(Math.ceil(base64.length / 4) * 4, '=')
  const binary = atob(padded)
  return new TextDecoder().decode(
    Uint8Array.from(binary, (character) => character.charCodeAt(0)),
  )
}

describe('Gmail outbound transport', () => {
  it.effect('encodes RFC reply headers as Gmail base64url', () =>
    Effect.sync(() => {
      const raw = gmailRawBase64Url(outbound)
      expect(raw).not.toContain('+')
      expect(raw).not.toContain('/')
      expect(raw).not.toContain('=')

      const mime = decodeBase64Url(raw)
      expect(mime).toContain('Subject: Re: Investor update')
      expect(mime).toContain('In-Reply-To: <original@example.com>')
      expect(mime).toContain(
        'References: <older@example.com> <original@example.com>',
      )
    }),
  )

  it.effect('stages and consumes the same provider draft id', () =>
    Effect.gen(function* () {
      const observed = yield* Ref.make<ReadonlyArray<unknown>>([])
      const gateway = GmailOutboundGateway.of({
        createDraft: (selectedAccount, input) =>
          Ref.update(observed, (values) => [
            ...values,
            { operation: 'create', account: selectedAccount, input },
          ]).pipe(
            Effect.as({
              id: 'gmail-draft-1',
              message: { id: 'draft-message-1', threadId: 'gmail-thread-1' },
            }),
          ),
        sendDraft: (selectedAccount, input) =>
          Ref.update(observed, (values) => [
            ...values,
            { operation: 'send', account: selectedAccount, input },
          ]).pipe(
            Effect.as({ id: 'gmail-message-1', threadId: 'gmail-thread-1' }),
          ),
        findSentMessages: () => Effect.succeed([]),
      })

      const providerSubmissionId = yield* stageGmailDraft(
        gateway,
        account,
        outbound,
        ProviderObjectId.make('gmail-thread-1'),
      )
      const receipt = yield* sendStagedGmailDraft(
        gateway,
        account,
        providerSubmissionId,
        'draft-1@gmail.com',
      )

      expect(providerSubmissionId).toBe('gmail-draft-1')
      expect(receipt).toEqual({
        provider: 'gmail',
        providerMessageId: 'gmail-message-1',
      })
      expect(yield* Ref.get(observed)).toMatchObject([
        {
          operation: 'create',
          account: { executorConnectionName: 'person@gmail.com' },
          input: { message: { threadId: 'gmail-thread-1' } },
        },
        { operation: 'send', input: { id: 'gmail-draft-1' } },
      ])
    }),
  )

  it.effect(
    'reconciles a consumed draft after the accepted response is lost',
    () =>
      Effect.gen(function* () {
        const sentDraftIds = yield* Ref.make<ReadonlyArray<string>>([])
        const searchedMessageIds = yield* Ref.make<ReadonlyArray<string>>([])
        const gateway = GmailOutboundGateway.of({
          createDraft: () => Effect.die('Draft was already staged.'),
          sendDraft: (_selectedAccount, input) =>
            Ref.update(sentDraftIds, (values) => [...values, input.id]).pipe(
              Effect.andThen(
                Effect.fail(
                  new GmailApiError({
                    operation: 'sendDraft',
                    reason: 'not_found',
                    statusCode: 404,
                    message:
                      'The draft was consumed before its response was observed.',
                  }),
                ),
              ),
            ),
          findSentMessages: (_selectedAccount, internetMessageId) =>
            Ref.update(searchedMessageIds, (values) => [
              ...values,
              internetMessageId,
            ]).pipe(
              Effect.as([
                { id: 'gmail-message-1', threadId: 'gmail-thread-1' },
              ]),
            ),
        })

        const receipt = yield* sendStagedGmailDraft(
          gateway,
          account,
          ProviderObjectId.make('gmail-draft-1'),
          '<draft-1@gmail.com>',
        )

        expect(receipt.providerMessageId).toBe('gmail-message-1')
        expect(yield* Ref.get(sentDraftIds)).toEqual(['gmail-draft-1'])
        expect(yield* Ref.get(searchedMessageIds)).toEqual([
          'draft-1@gmail.com',
        ])
      }),
  )

  it.effect('treats any drafts.send 404 as ambiguous', () =>
    Effect.gen(function* () {
      const gateway = GmailOutboundGateway.of({
        createDraft: () => Effect.die('Draft was already staged.'),
        sendDraft: () =>
          Effect.fail(
            new GmailApiError({
              operation: 'sendDraft',
              reason: 'rejected',
              statusCode: 404,
              message: 'The draft send result is unavailable.',
            }),
          ),
        findSentMessages: () =>
          Effect.succeed([
            { id: 'gmail-message-1', threadId: 'gmail-thread-1' },
          ]),
      })

      const receipt = yield* sendStagedGmailDraft(
        gateway,
        account,
        ProviderObjectId.make('gmail-draft-1'),
        '<draft-1@gmail.com>',
      )

      expect(receipt).toMatchObject({
        provider: 'gmail',
        providerMessageId: 'gmail-message-1',
      })
    }),
  )

  it.effect('keeps an unreconciled consumed draft in unknown state', () =>
    Effect.gen(function* () {
      const gateway = GmailOutboundGateway.of({
        createDraft: () => Effect.die('Draft was already staged.'),
        sendDraft: () =>
          Effect.fail(
            new GmailApiError({
              operation: 'sendDraft',
              reason: 'not_found',
              statusCode: 404,
              message: 'The Gmail draft no longer exists.',
            }),
          ),
        findSentMessages: () => Effect.succeed([]),
      })

      const error = yield* sendStagedGmailDraft(
        gateway,
        account,
        ProviderObjectId.make('gmail-draft-1'),
        'draft-1@gmail.com',
      ).pipe(Effect.flip)

      expect(error).toBeInstanceOf(MailTransportSendError)
      expect(error).toMatchObject({
        operation: 'sendDraft',
        deliveryState: 'unknown',
        code: 'NOT_FOUND',
      })
    }),
  )

  it.effect('does not let a later auth error unlock another delivery', () =>
    Effect.gen(function* () {
      const gateway = GmailOutboundGateway.of({
        createDraft: () => Effect.die('Draft was already staged.'),
        sendDraft: () =>
          Effect.fail(
            new GmailApiError({
              operation: 'sendDraft',
              reason: 'unauthorized',
              statusCode: 401,
              message: 'The credential expired during a Workflow replay.',
            }),
          ),
        findSentMessages: () =>
          Effect.fail(
            new GmailApiError({
              operation: 'listMessages',
              reason: 'unauthorized',
              statusCode: 401,
              message: 'Reconciliation also requires renewed credentials.',
            }),
          ),
      })

      const error = yield* sendStagedGmailDraft(
        gateway,
        account,
        ProviderObjectId.make('gmail-draft-1'),
        'draft-1@gmail.com',
      ).pipe(Effect.flip)

      expect(error).toMatchObject({
        operation: 'reconcileDraft',
        deliveryState: 'unknown',
        code: 'UNAUTHORIZED',
      })
    }),
  )
})
