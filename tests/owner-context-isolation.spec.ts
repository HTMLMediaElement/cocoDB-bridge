/** Ticket isolation: a worker's system prompt names its own ticket, and a report cannot carry another ticket's relayed result. */
import { expect, it, vi } from 'vitest'
import { foreignNotices, relayedNotices } from '../src/app/notices.ts'
import { ticketIsolationInstructions } from '../src/executor/dsh.ts'
import type { Store } from '../src/app/store.ts'

const isolation = (id: string) => ticketIsolationInstructions({ id, channels: [{ source: 'github', thread: 'github:31', address: {} }] })

it('names the ticket and its source thread in the worker system prompt, and only its own ticket', () => {
  const prompt = isolation('abc123')
  expect(prompt).toContain('ticket abc123')
  expect(prompt).toContain('github:31')
  expect(prompt).not.toContain('ticket def456')
  // A ticket without a GitHub channel still gets the isolation section, keyed by its id.
  expect(ticketIsolationInstructions({ id: 'feishu-ticket', channels: [] })).toContain('ticket feishu-ticket')
})

it('reads relayed notices per ticket and reports the ticket a summary quotes', () => {
  const relays = [
    { id: 'r1', text: JSON.stringify({ kind: 'worker_report', ticket: { id: 'a' }, summary: 'finished the parser rewrite with tests passing' }) },
    { id: 'r2', text: JSON.stringify({ kind: 'worker_report', ticket: { id: 'b' }, summary: 'rewrote the parser module and its tests, then had a peer reviewer read every diff' }) },
  ]
  const store = { get: vi.fn(() => relays) } as unknown as Pick<Store, 'get'>
  const notices = relayedNotices(store, 'relay-queue')
  expect(notices.map(item => item.ticketId)).toEqual(['a', 'b'])
  expect(foreignNotices(notices, 'a', 'Done: rewrote the parser module and its tests, then had a peer reviewer read every diff')).toEqual(['b'])
  expect(foreignNotices(notices, 'a', 'Done: rewrote the parser module; its own tests and a reviewer came later')).toEqual([])
  // A short shared phrase is not evidence of quoting another ticket.
  // An empty or unreadable queue never refuses a report.
  expect(relayedNotices({ get: vi.fn(() => undefined) } as unknown as Pick<Store, 'get'>, 'relay-queue')).toEqual([])
  expect(relayedNotices({ get: vi.fn(() => [{ id: 1 }]) } as unknown as Pick<Store, 'get'>, 'relay-queue')).toEqual([])
})
