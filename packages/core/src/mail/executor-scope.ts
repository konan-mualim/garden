import type { MailboxAccessLevel } from './values.js'

const GARDEN_MAIL_EXECUTOR_TOOLKIT_PATTERN =
  /^garden-mail-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

/** Validates the only toolkit namespace Garden Mail may provision. */
export const isGardenMailExecutorToolkit = (slug: string) =>
  GARDEN_MAIL_EXECUTOR_TOOLKIT_PATTERN.test(slug)

/**
 * Gives one exact member/agent/Gmail authority one deterministic toolkit.
 * Read and write connections are canonicalized before hashing, so ordering or
 * duplicate rows cannot mint another identity while any grant change must.
 * The first 128 digest bits are formatted as a UUID-shaped opaque identifier
 * so producer and Executor host share one canonical namespace contract.
 */
export const gardenMailExecutorToolkitSlug = async (input: {
  readonly workspaceId: string
  readonly userId: string
  readonly agentId: string
  readonly connectionNames: readonly string[]
  readonly writableConnectionNames: readonly string[]
}) => {
  const connectionNames = [...new Set(input.connectionNames)].sort()
  const writableConnectionNames = [
    ...new Set(input.writableConnectionNames),
  ].sort()
  const digest = new Uint8Array(
    await crypto.subtle.digest(
      'SHA-256',
      new TextEncoder().encode(
        JSON.stringify({
          workspaceId: input.workspaceId,
          userId: input.userId,
          agentId: input.agentId,
          connectionNames,
          writableConnectionNames,
        }),
      ),
    ),
  )
  const hex = Array.from(digest.slice(0, 16), (byte) =>
    byte.toString(16).padStart(2, '0'),
  ).join('')
  return `garden-mail-${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

export type MailExecutorAccessGrant = {
  readonly mailboxId: string
  readonly accessLevel: typeof MailboxAccessLevel.Type
}

const mailAccessRank: Readonly<Record<typeof MailboxAccessLevel.Type, number>> =
  { viewer: 0, editor: 1, owner: 2 }

/** Returns the less-privileged grant from member and agent access rows. */
export const minimumMailExecutorAccess = (
  member: typeof MailboxAccessLevel.Type,
  agent: typeof MailboxAccessLevel.Type,
): typeof MailboxAccessLevel.Type =>
  mailAccessRank[member] <= mailAccessRank[agent] ? member : agent

/** Intersects member and agent grants and retains their lower authority. */
export const intersectMailExecutorAccess = (
  memberAccess: readonly MailExecutorAccessGrant[],
  agentAccess: readonly MailExecutorAccessGrant[],
): MailExecutorAccessGrant[] => {
  const memberByMailbox = new Map(
    memberAccess.map((access) => [access.mailboxId, access.accessLevel]),
  )
  return agentAccess.flatMap((agentGrant) => {
    const memberLevel = memberByMailbox.get(agentGrant.mailboxId)
    return memberLevel === undefined
      ? []
      : [
          {
            mailboxId: agentGrant.mailboxId,
            accessLevel: minimumMailExecutorAccess(
              memberLevel,
              agentGrant.accessLevel,
            ),
          },
        ]
  })
}

/** Projects effective mailbox grants onto canonical Executor connections. */
export const mailExecutorConnectionAuthority = (
  mailboxAccess: readonly MailExecutorAccessGrant[],
  syncAccounts: ReadonlyArray<{
    readonly mailboxId: string
    readonly connectionName: string
  }>,
): {
  readonly connectionNames: string[]
  readonly writableConnectionNames: string[]
} => {
  const accessByMailbox = new Map(
    mailboxAccess.map((access) => [access.mailboxId, access.accessLevel]),
  )
  const connectionNames = [
    ...new Set(
      syncAccounts
        .filter((account) => accessByMailbox.has(account.mailboxId))
        .map((account) => account.connectionName.trim())
        .filter(Boolean),
    ),
  ].sort()
  const writableConnectionNames = [
    ...new Set(
      syncAccounts.flatMap((account) =>
        accessByMailbox.has(account.mailboxId) &&
        accessByMailbox.get(account.mailboxId) !== 'viewer'
          ? [account.connectionName.trim()]
          : [],
      ),
    ),
  ]
    .filter(Boolean)
    .sort()
  return { connectionNames, writableConnectionNames }
}
