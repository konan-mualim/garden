/// <reference types="@cloudflare/workers-types" />

import {
  MailSyncAccountId,
  NonEmptyString,
  ProviderObjectId,
  UserId,
} from '@garden/core/mail'
import { Context, Effect, Schema } from 'effect'
import {
  GmailApiError,
  GmailCreateDraftInput,
  type GmailCreateDraftResponse,
  type GmailMessageReference,
  type GmailMessageResponse,
  GmailSendDraftInput,
} from './gmail-client.ts'
import type {
  MailAttachment,
  MailTransportAddress,
  OutboundMail,
} from './model.ts'
import { MailTransportSendError } from './transport.ts'

export const GmailOutboundAccount = Schema.Struct({
  syncAccountId: MailSyncAccountId,
  userId: UserId,
  executorIntegration: NonEmptyString,
  executorConnectionName: NonEmptyString,
})
export interface GmailOutboundAccount extends Schema.Schema.Type<
  typeof GmailOutboundAccount
> {}

export class GmailOutboundGatewayError extends Schema.TaggedErrorClass<GmailOutboundGatewayError>()(
  'GmailOutboundGatewayError',
  {
    operation: Schema.String,
    reason: Schema.Literals([
      'credential_unavailable',
      'credential_resolution_failed',
      'provider_failed',
    ]),
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export interface GmailOutboundGatewayService {
  /** Creates the provider-owned one-shot draft consumed by durable delivery. */
  readonly createDraft: (
    account: GmailOutboundAccount,
    input: GmailCreateDraftInput,
  ) => Effect.Effect<
    GmailCreateDraftResponse,
    GmailOutboundGatewayError | GmailApiError
  >
  /** Consumes one stable Gmail draft id; retrying cannot send a second draft. */
  readonly sendDraft: (
    account: GmailOutboundAccount,
    input: GmailSendDraftInput,
  ) => Effect.Effect<
    GmailMessageResponse,
    GmailOutboundGatewayError | GmailApiError
  >
  /** Reconciles an ambiguous send through Garden's stable RFC Message-ID. */
  readonly findSentMessages: (
    account: GmailOutboundAccount,
    internetMessageId: string,
  ) => Effect.Effect<
    ReadonlyArray<GmailMessageReference>,
    GmailOutboundGatewayError | GmailApiError
  >
}

/** Executor adapter port; implementations must never return or persist a token. */
export class GmailOutboundGateway extends Context.Service<
  GmailOutboundGateway,
  GmailOutboundGatewayService
>()('@garden/server/GmailOutboundGateway') {}

/** Rejects newline-bearing values before they reach an RFC header. */
const headerValue = (value: string): string => {
  if (/\r|\n/.test(value)) return value.replace(/[\r\n]+/g, ' ').trim()
  return value.trim()
}

/** Encodes arbitrary bytes without relying on Node Buffer in Workers. */
const base64 = (bytes: Uint8Array): string => {
  let binary = ''
  const chunkSize = 0x8000
  for (let offset = 0; offset < bytes.length; offset += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(offset, offset + chunkSize))
  }
  return btoa(binary)
}

const base64Text = (value: string): string =>
  base64(new TextEncoder().encode(value))

const wrappedBase64 = (bytes: Uint8Array): string =>
  base64(bytes)
    .match(/.{1,76}/g)
    ?.join('\r\n') ?? ''

const encodedWord = (value: string): string =>
  /^[\x20-\x7e]*$/.test(value)
    ? headerValue(value)
    : `=?UTF-8?B?${base64Text(value)}?=`

const formattedAddress = (value: MailTransportAddress): string =>
  value.name === undefined
    ? `<${headerValue(value.address)}>`
    : `${encodedWord(value.name)} <${headerValue(value.address)}>`

const addressList = (values: ReadonlyArray<MailTransportAddress>): string =>
  values.map(formattedAddress).join(', ')

const contentPart = (
  mediaType: 'text/plain' | 'text/html',
  content: string,
): string =>
  [
    `Content-Type: ${mediaType}; charset=UTF-8`,
    'Content-Transfer-Encoding: base64',
    '',
    wrappedBase64(new TextEncoder().encode(content)),
  ].join('\r\n')

/** Builds the canonical body section, nesting text/html when both are present. */
const messageBody = (mail: OutboundMail, boundarySeed: string): string => {
  if (mail.html === undefined) return contentPart('text/plain', mail.text)
  const boundary = `garden_alt_${boundarySeed}`
  return [
    `Content-Type: multipart/alternative; boundary="${boundary}"`,
    '',
    `--${boundary}`,
    contentPart('text/plain', mail.text),
    `--${boundary}`,
    contentPart('text/html', mail.html),
    `--${boundary}--`,
  ].join('\r\n')
}

const attachmentPart = (attachment: MailAttachment): string => {
  const disposition =
    attachment._tag === 'Inline'
      ? `inline; filename="${headerValue(attachment.filename)}"`
      : `attachment; filename="${headerValue(attachment.filename)}"`
  return [
    `Content-Type: ${headerValue(attachment.mediaType)}; name="${headerValue(attachment.filename)}"`,
    'Content-Transfer-Encoding: base64',
    `Content-Disposition: ${disposition}`,
    ...(attachment._tag === 'Inline'
      ? [`Content-ID: <${headerValue(attachment.contentId)}>`]
      : []),
    '',
    wrappedBase64(attachment.content),
  ].join('\r\n')
}

/** Serializes one complete RFC 5322 message for Gmail users.messages.send. */
export const gmailRawMessage = (mail: OutboundMail): string => {
  const messageId = mail.headers['Message-ID'] ?? 'garden-message'
  const boundarySeed = messageId.replace(/[^a-zA-Z0-9]/g, '').slice(0, 48)
  const headers = [
    'MIME-Version: 1.0',
    `From: ${formattedAddress(mail.from)}`,
    `To: ${addressList(mail.to)}`,
    ...(mail.cc.length === 0 ? [] : [`Cc: ${addressList(mail.cc)}`]),
    ...(mail.bcc.length === 0 ? [] : [`Bcc: ${addressList(mail.bcc)}`]),
    ...(mail.replyTo === undefined
      ? []
      : [`Reply-To: ${formattedAddress(mail.replyTo)}`]),
    `Subject: ${encodedWord(mail.subject)}`,
    ...Object.entries(mail.headers).map(
      ([name, value]) => `${headerValue(name)}: ${headerValue(value)}`,
    ),
  ]
  const body = messageBody(mail, boundarySeed)
  if (mail.attachments.length === 0) {
    return [...headers, body, ''].join('\r\n')
  }
  const mixedBoundary = `garden_mixed_${boundarySeed}`
  return [
    ...headers,
    `Content-Type: multipart/mixed; boundary="${mixedBoundary}"`,
    '',
    `--${mixedBoundary}`,
    body,
    ...mail.attachments.flatMap((attachment) => [
      `--${mixedBoundary}`,
      attachmentPart(attachment),
    ]),
    `--${mixedBoundary}--`,
    '',
  ].join('\r\n')
}

/** Converts RFC bytes into Gmail's unpadded URL-safe base64 representation. */
export const gmailRawBase64Url = (mail: OutboundMail): string =>
  base64Text(gmailRawMessage(mail))
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/g, '')

type GmailGatewayError = GmailOutboundGatewayError | GmailApiError

/** Classifies only draft creation, which precedes any recipient-visible send. */
const gmailDraftCreationFailureState = (
  cause: GmailGatewayError,
): 'definitive_failure' | 'unknown' => {
  if (cause._tag === 'GmailOutboundGatewayError') {
    return cause.reason === 'provider_failed' ? 'unknown' : 'definitive_failure'
  }
  if (cause.reason === 'unauthorized' || cause.reason === 'forbidden') {
    return 'definitive_failure'
  }
  if (cause.reason === 'not_found') return 'definitive_failure'
  if (
    cause.reason === 'rejected' &&
    cause.statusCode !== undefined &&
    cause.statusCode >= 400 &&
    cause.statusCode < 500 &&
    cause.statusCode !== 408 &&
    cause.statusCode !== 429
  ) {
    return 'definitive_failure'
  }
  return 'unknown'
}

/** Preserves whether a provider rejection is safe for product-level retry. */
const gmailTransportError = (
  operation: 'createDraft' | 'sendDraft' | 'reconcileDraft',
  cause: GmailGatewayError,
  deliveryState = operation === 'createDraft'
    ? gmailDraftCreationFailureState(cause)
    : 'unknown',
): MailTransportSendError =>
  new MailTransportSendError({
    provider: 'gmail',
    operation,
    deliveryState,
    message: cause.message,
    code:
      cause._tag === 'GmailApiError'
        ? cause.reason.toUpperCase()
        : cause.reason.toUpperCase(),
    cause,
  })

/** Creates the stable provider draft in its own Workflow checkpoint. */
export const stageGmailDraft = Effect.fn('GmailDelivery.stageDraft')(function* (
  gmail: GmailOutboundGatewayService,
  account: GmailOutboundAccount,
  mail: OutboundMail,
  threadId: ProviderObjectId | null,
) {
  const draft = yield* gmail
    .createDraft(
      account,
      GmailCreateDraftInput.make({
        message: {
          raw: gmailRawBase64Url(mail),
          ...(threadId === null ? {} : { threadId }),
        },
      }),
    )
    .pipe(Effect.mapError((cause) => gmailTransportError('createDraft', cause)))
  return ProviderObjectId.make(draft.id)
})

/** Removes RFC brackets before using Gmail's documented rfc822msgid operator. */
const messageIdSearchValue = (internetMessageId: string): string =>
  internetMessageId.trim().replace(/^<+|>+$/g, '')

/**
 * Resolves an uncertain drafts.send without issuing a different send. Zero or
 * multiple matches remain unknown: neither state proves a safe product retry.
 */
const reconcileGmailDraft = Effect.fn('GmailDelivery.reconcileDraft')(
  function* (
    gmail: GmailOutboundGatewayService,
    account: GmailOutboundAccount,
    internetMessageId: string,
    originalCause: GmailGatewayError,
  ) {
    const matches = yield* gmail
      .findSentMessages(account, messageIdSearchValue(internetMessageId))
      .pipe(
        Effect.mapError((cause) =>
          gmailTransportError('reconcileDraft', cause, 'unknown'),
        ),
      )
    const match = matches.length === 1 ? matches[0] : undefined
    if (match !== undefined) {
      return {
        provider: 'gmail',
        providerMessageId: ProviderObjectId.make(match.id),
      }
    }
    return yield* gmailTransportError('sendDraft', originalCause, 'unknown')
  },
)

/**
 * Consumes one Gmail draft. Any ambiguous response is reconciled by the stable
 * Message-ID; unresolved ambiguity fails the Workflow step without unlocking
 * a second delivery attempt.
 */
export const sendStagedGmailDraft = Effect.fn('GmailDelivery.sendStagedDraft')(
  function* (
    gmail: GmailOutboundGatewayService,
    account: GmailOutboundAccount,
    providerSubmissionId: ProviderObjectId,
    internetMessageId: string,
  ) {
    const outcome = yield* gmail
      .sendDraft(
        account,
        GmailSendDraftInput.make({ id: providerSubmissionId }),
      )
      .pipe(Effect.result)
    if (outcome._tag === 'Success') {
      return {
        provider: 'gmail',
        providerMessageId: ProviderObjectId.make(outcome.success.id),
      }
    }
    // A Workflow replay can follow an earlier accepted response that was lost.
    // No later send error, including auth failure, proves that did not happen.
    return yield* reconcileGmailDraft(
      gmail,
      account,
      internetMessageId,
      outcome.failure,
    )
  },
)
