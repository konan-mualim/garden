export type MailReplySource = {
  senderAddress: string
  recipients: ReadonlyArray<{
    kind: 'to' | 'cc' | 'bcc'
    address: string
  }>
}

/**
 * Builds RFC-style Reply all fields: sender/original To remain To, original Cc
 * remains Cc, Bcc is never disclosed, and every owned mailbox identity is
 * excluded case-insensitively.
 */
export function replyAllRecipientValues(
  source: MailReplySource,
  ownAddresses: ReadonlyArray<string>,
): { to: string; cc: string } {
  const owned = new Set(
    ownAddresses.map((address) => address.trim().toLowerCase()),
  )
  const uniqueExternalAddresses = (
    addresses: ReadonlyArray<string>,
    excluded: ReadonlySet<string>,
  ) => {
    const seen = new Set(excluded)
    return addresses.filter((address) => {
      const normalized = address.trim().toLowerCase()
      if (seen.has(normalized)) return false
      seen.add(normalized)
      return true
    })
  }
  const to = uniqueExternalAddresses(
    [
      source.senderAddress,
      ...source.recipients
        .filter((recipient) => recipient.kind === 'to')
        .map((recipient) => recipient.address),
    ],
    owned,
  )
  const cc = uniqueExternalAddresses(
    source.recipients
      .filter((recipient) => recipient.kind === 'cc')
      .map((recipient) => recipient.address),
    new Set([...owned, ...to.map((address) => address.trim().toLowerCase())]),
  )
  return { to: to.join(', '), cc: cc.join(', ') }
}
