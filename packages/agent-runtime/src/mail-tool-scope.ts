import type {
  ConversationId,
  MailboxAccessLevel,
  MailboxId,
} from '@garden/core/mail'
export {
  intersectMailExecutorAccess as intersectMailAccess,
  mailExecutorConnectionAuthority as mailExecutorConnectionScope,
  minimumMailExecutorAccess as minimumMailAccess,
  type MailExecutorAccessGrant as MailAccessGrant,
} from '@garden/core/mail'

export type MailAgentToolScope = {
  readonly mailboxes: ReadonlyArray<{
    readonly mailboxId: MailboxId
    readonly accessLevel: typeof MailboxAccessLevel.Type
  }>
  readonly selectedConversationId: ConversationId | null
}

/** Only provider accounts that can still execute may enter an Inbox toolkit. */
export const MAIL_EXECUTOR_ACTIVE_SYNC_STATUSES = [
  'connected',
  'syncing',
  'ready',
  'degraded',
] as const
