import { describe, expect, it } from 'vitest'
import {
  intersectMailAccess,
  MAIL_EXECUTOR_ACTIVE_SYNC_STATUSES,
  mailExecutorConnectionScope,
} from './mail-tool-scope'

describe('Inbox Executor Gmail authority', () => {
  it('hard-denies disconnected provider accounts', () => {
    expect(MAIL_EXECUTOR_ACTIVE_SYNC_STATUSES).not.toContain('disconnected')
  })

  it('keeps exact shared connections and removes writes from either-side viewers', () => {
    const mailboxAccess = intersectMailAccess(
      [
        { mailboxId: 'member-viewer', accessLevel: 'viewer' },
        { mailboxId: 'agent-viewer', accessLevel: 'owner' },
        { mailboxId: 'shared-editor', accessLevel: 'owner' },
        { mailboxId: 'member-only', accessLevel: 'owner' },
      ],
      [
        { mailboxId: 'member-viewer', accessLevel: 'owner' },
        { mailboxId: 'agent-viewer', accessLevel: 'viewer' },
        { mailboxId: 'shared-editor', accessLevel: 'editor' },
        { mailboxId: 'agent-only', accessLevel: 'owner' },
      ],
    )

    expect(mailboxAccess).toEqual([
      { mailboxId: 'member-viewer', accessLevel: 'viewer' },
      { mailboxId: 'agent-viewer', accessLevel: 'viewer' },
      { mailboxId: 'shared-editor', accessLevel: 'editor' },
    ])
    expect(
      mailExecutorConnectionScope(mailboxAccess, [
        { mailboxId: 'member-viewer', connectionName: 'gmail_member_viewer' },
        { mailboxId: 'agent-viewer', connectionName: 'gmail_agent_viewer' },
        { mailboxId: 'shared-editor', connectionName: 'gmail_editor' },
        { mailboxId: 'agent-only', connectionName: 'gmail_agent_only' },
      ]),
    ).toEqual({
      connectionNames: [
        'gmail_agent_viewer',
        'gmail_editor',
        'gmail_member_viewer',
      ],
      writableConnectionNames: ['gmail_editor'],
    })
  })
})
