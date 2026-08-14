import { describe, expect, it } from 'vitest'
import {
  clearPersistedInboxMcpServersBeforeRestore,
  mailExecutorScopeChanged,
  readMailExecutorConnectionNames,
  readWritableMailExecutorConnectionNames,
  replaceMailExecutorConnectionNames,
} from './mail-runtime-scope'

const createStorage = (
  initialConnectionNames: string[],
  initialWritableConnectionNames: string[] = [],
) => {
  const names = new Set(initialConnectionNames)
  const writableNames = new Set(initialWritableConnectionNames)
  return {
    exec(query: string, ...bindings: unknown[]) {
      if (query.startsWith('select')) {
        const selected = query.includes('write_connection')
          ? writableNames
          : names
        return [...selected]
          .sort()
          .map((connection_name) => ({ connection_name }))
      }
      const selected = query.includes('write_connection')
        ? writableNames
        : names
      if (query.startsWith('delete')) selected.clear()
      if (query.startsWith('insert')) selected.add(String(bindings[0]))
      return []
    },
  } as unknown as Pick<SqlStorage, 'exec'>
}

describe('Inbox Executor connection scope persistence', () => {
  it('restores the old scope after a failed reload so the retry reloads', () => {
    const storage = createStorage(['gmail-old'], ['gmail-old'])
    const previous = readMailExecutorConnectionNames(storage)
    const previousWritable = readWritableMailExecutorConnectionNames(storage)

    replaceMailExecutorConnectionNames(storage, ['gmail-new'], [])
    replaceMailExecutorConnectionNames(storage, previous, previousWritable)

    const persisted = readMailExecutorConnectionNames(storage)
    const persistedWritable = readWritableMailExecutorConnectionNames(storage)
    expect(persisted).toEqual(['gmail-old'])
    expect(persistedWritable).toEqual(['gmail-old'])
    expect(
      mailExecutorScopeChanged(persisted, ['gmail-new'], persistedWritable, []),
    ).toBe(true)
  })

  it('reloads when a connection changes from writable to viewer-only', () => {
    expect(mailExecutorScopeChanged(['gmail'], ['gmail'], ['gmail'], [])).toBe(
      true,
    )
  })

  it('rejects writable connections outside the readable authority', () => {
    expect(() =>
      replaceMailExecutorConnectionNames(
        createStorage([]),
        ['gmail-readable'],
        ['gmail-foreign'],
      ),
    ).toThrow('Writable Inbox connections must also be readable')
  })

  it('deletes even a route-matching Executor row before SDK restoration', () => {
    const rows = new Map([
      [
        'executor',
        {
          id: 'executor',
          server_url: 'rpc:garden-mail-runtime-1',
          server_options: JSON.stringify({
            bindingName: 'EXECUTOR_MCP_SESSION',
            props: { session: { resource: { kind: 'toolkit' } } },
          }),
        },
      ],
    ])
    const storage = {
      exec(query: string) {
        if (query === 'delete from cf_agents_mcp_servers') rows.clear()
        return []
      },
    } as unknown as Pick<SqlStorage, 'exec'>

    clearPersistedInboxMcpServersBeforeRestore(storage)

    expect(rows.size).toBe(0)
  })
})
