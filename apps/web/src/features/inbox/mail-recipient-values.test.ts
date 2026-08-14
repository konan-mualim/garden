import { describe, expect, it } from 'vitest'
import { replyAllRecipientValues } from './mail-recipient-values'

describe('replyAllRecipientValues', () => {
  it('excludes every owned identity and never reveals Bcc recipients', () => {
    expect(
      replyAllRecipientValues(
        {
          senderAddress: 'sender@example.com',
          recipients: [
            { kind: 'to', address: 'KIXEYEMS0@GMAIL.COM' },
            { kind: 'to', address: 'teammate@example.com' },
            { kind: 'cc', address: 'copy@example.com' },
            { kind: 'cc', address: 'teammate@example.com' },
            { kind: 'bcc', address: 'private@example.com' },
          ],
        },
        ['kixeyems0@gmail.com', 'me@garden.test'],
      ),
    ).toEqual({
      to: 'sender@example.com, teammate@example.com',
      cc: 'copy@example.com',
    })
  })
})
