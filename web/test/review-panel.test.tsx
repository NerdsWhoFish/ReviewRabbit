// @vitest-environment happy-dom
import assert from 'node:assert/strict'
import { act } from 'react'
import { afterEach, beforeEach, test, vi } from 'vitest'
import type { Annotation, Decision, Review } from '../src/review-api.ts'
import { ReviewPanel } from '../src/review-panel.tsx'
import { draftStorageKey } from '../src/review-draft.ts'
import { changeField, jsonResponse, mount, review } from './render-helpers.ts'

const before = Array.from({ length: 40 }, (_, index) => `line ${index + 1}\n`).join('')
const after = before.replace('line 1\n', 'first\n').replace('line 40\n', 'last\n')
const sample = review({ files: [{ path: 'notes.txt', before, after }] })
const storageKey = draftStorageKey(sample.id, sample.revision)

function panel(item: Review, onComplete: (action: Decision) => void = () => {}, onRefresh = () => {}) {
  return <ReviewPanel review={item} wrapLines onWrapLinesChange={() => {}} sessionLabel="Agent" backTo="#inbox"
    onRefresh={onRefresh} onComplete={onComplete} onSelectPRFile={() => {}} onDismissPR={() => {}} />
}

function button(container: Element, name: string | RegExp) {
  const found = Array.from(container.querySelectorAll('button')).find(element =>
    typeof name === 'string' ? element.textContent?.trim() === name || element.getAttribute('aria-label') === name
      : name.test(element.textContent ?? ''))
  if (!found) throw new Error('No button ' + String(name))
  return found
}

async function addInlineComment(container: Element, line: number, body: string) {
  await act(async () => button(container, `Comment on after line ${line}`).click())
  const field = container.querySelector<HTMLTextAreaElement>('#review-note')
  assert.ok(field, 'editor opens')
  await act(async () => changeField(field, body))
  await act(async () => button(container, 'Add comment').click())
}

let fetch: ReturnType<typeof vi.fn>

beforeEach(() => {
  sessionStorage.clear()
  let draftSequence = 0
  fetch = vi.fn(async (url: string, init?: RequestInit) => {
    if (url.endsWith('/draft-note')) {
      const { id, comment } = JSON.parse(String(init?.body))
      return jsonResponse({ draftSequence: ++draftSequence, note: comment ? { id, ...comment, version: `v${draftSequence}` } : undefined })
    }
    return new Response(null, { status: 204 })
  })
  vi.stubGlobal('fetch', fetch)
})

afterEach(() => {
  document.body.replaceChildren()
})

test('delivery updates are announced separately and do not change a saved denial', async () => {
  const denied = { ...sample, status: 'denied' as const }
  const view = await mount(panel(denied))
  assert.equal(view.container.querySelector('.delivery'), null)
  for (const [deliveryStatus, label] of [
    ['pending', 'Waiting for agent'],
    ['claim_only', 'Waiting for next prompt or resume'],
    ['failed', 'Feedback could not be handed off'],
    ['uncertain', 'Handoff unconfirmed'],
    ['delivered', 'Handed off to agent host'],
  ]) {
    await view.rerender(panel({ ...denied, deliveryStatus }))
    assert.equal(view.container.querySelector('.delivery[role="status"]')?.textContent, label)
    assert.equal(view.container.querySelector('.status-badge[role="status"]')?.textContent, 'Denied')
  }
  view.unmount()
})

test('approving sends the revision and the drafted comments, then clears the draft', async () => {
  const onComplete = vi.fn()
  const view = await mount(panel(sample, onComplete))
  await addInlineComment(view.container, 2, '  Rename this.  ')

  await act(async () => button(view.container, 'Approve with notes').click())
  const [url, init] = fetch.mock.calls[1] as [string, RequestInit]
  const { id } = JSON.parse(String((fetch.mock.calls[0][1] as RequestInit).body))
  assert.equal(url, '/api/reviews/review-1/decision')
  assert.deepEqual(JSON.parse(String(init.body)), {
    revision: 'rev-1',
    action: 'approve',
    drafts: [{ id, version: 'v1', path: 'notes.txt', side: 'new', line: 2, body: 'Rename this.' }],
  })
  assert.deepEqual(onComplete.mock.calls, [['approve']])
  assert.equal(sessionStorage.getItem(storageKey), null)
  view.unmount()
})

test('blocking decisions wait for agent reviews while the diff and note editor remain usable', async () => {
  const held = {
    ...sample,
    agentReviewPending: true,
    agentReviews: [
      { id: 'check-1', name: 'adversarial', status: 'running' as const },
      { id: 'check-2', name: 'correctness', status: 'denied' as const, reason: 'Handle missing inputs.' },
    ],
  }
  const view = await mount(panel(held))
  assert.equal(button(view.container, 'Approve').disabled, true)
  assert.match(view.container.querySelector('[aria-label="Selected review"]')?.textContent ?? '', /Agent review in progress/)
  assert.match(view.container.querySelector('.agent-review-results')?.textContent ?? '', /Changes requestedHandle missing inputs\./)
  await addInlineComment(view.container, 2, 'A human can draft a note while this runs.')
  assert.equal(button(view.container, 'Request changes').disabled, true)
  assert.ok(!view.container.textContent?.includes('Send to agent'))
  const [saveURL, saveInit] = fetch.mock.calls[0] as [string, RequestInit]
  assert.equal(saveURL, '/api/reviews/review-1/draft-note')
  const { id, ...saved } = JSON.parse(String(saveInit.body))
  assert.ok(id)
  assert.deepEqual(saved, {
    revision: 'rev-1',
    comment: { path: 'notes.txt', side: 'new', line: 2, body: 'A human can draft a note while this runs.' },
  })

  const skip = button(view.container, 'Skip adversarial')
  skip.focus()
  await act(async () => skip.click())
  const [url, init] = fetch.mock.calls[1] as [string, RequestInit]
  assert.equal(url, '/api/reviews/review-1/agent-reviewers/skip')
  assert.deepEqual(JSON.parse(String(init.body)), { id: 'check-1' })
  assert.equal(document.activeElement?.textContent, 'Agent reviews')

  await view.rerender(panel({
    ...held, agentReviewPending: false,
    agentReviews: [{ id: 'check-1', name: 'adversarial', status: 'skipped' }, held.agentReviews[1]],
  }))
  assert.match(view.container.querySelector('.agent-review-results')?.textContent ?? '', /adversarialSkipped/)
  assert.equal(button(view.container, 'Approve with notes').disabled, false)
  assert.equal(button(view.container, 'Request changes').disabled, false)
  view.unmount()
})

test('non-blocking review shows saved notes and the diff alongside agent review progress', async () => {
  const view = await mount(panel(review({
    ...sample, mode: 'non-blocking', checkStage: 'reviewers', agentReviewPending: true,
    humanDrafts: [{ id: 'durable', body: 'A note saved on another device.' }],
  })))
  assert.match(view.container.textContent ?? '', /AI review/)
  assert.match(view.container.querySelector('.review-notes')?.textContent ?? '', /A note saved on another device/)
  assert.equal(button(view.container, 'Add note').disabled, false)
  assert.equal(view.container.querySelector('.review-actions'), null)
  assert.equal(button(view.container, 'Comment on after line 2').getAttribute('aria-disabled'), null)
  view.unmount()
})

test('the selected diff remains available through queue, lint and language server checks', async () => {
  const queued = { ...sample, status: 'linting' as const, checkStage: 'queued' as const }
  const view = await mount(panel(queued))
  for (const [stage, label] of [['queued', 'Queued'], ['lint', 'Linting'], ['lsp', 'Checking language servers']] as const) {
    await view.rerender(panel({ ...queued, checkStage: stage }))
    assert.ok(view.container.querySelector('.review-header')?.textContent?.includes(label))
    assert.match(view.container.querySelector('.review-changes')?.textContent ?? '', /first/)
    assert.equal(view.container.querySelector('.review-actions'), null)
  }
  view.unmount()
})

test('known file and write failures stay visible while remaining writes are unconfirmed', async () => {
  const view = await mount(panel(review({
    ...sample, status: 'released', handoff: 'unconfirmed',
    application: { failed: true, files: [{ path: 'notes.txt', applied: false }] },
  })))
  const header = view.container.querySelector('.review-header')?.textContent ?? ''
  assert.match(header, /Application unconfirmed/)
  assert.match(header, /A write in this batch failed/)
  assert.match(header, /notes\.txt · Does not match the reviewed change/)
  view.unmount()
})

test('blocking review can request changes using a denied reviewer verdict', async () => {
  const view = await mount(panel(review({
    ...sample, mode: 'blocking',
    agentReviews: [{ id: 'check-1', name: 'adversarial', status: 'denied', reason: 'Handle missing inputs.' }],
  })))
  assert.equal(button(view.container, 'Request changes').disabled, false)
  await act(async () => button(view.container, 'Request changes').click())
  const [url, init] = fetch.mock.calls[0] as [string, RequestInit]
  assert.equal(url, '/api/reviews/review-1/decision')
  assert.deepEqual(JSON.parse(String(init.body)), { revision: 'rev-1', action: 'request_changes', drafts: [] })
  view.unmount()
})

test('a failed async save retains the open note and retries the same ID', async () => {
  const view = await mount(panel(sample))
  fetch.mockResolvedValueOnce(jsonResponse({ error: 'Temporary failure' }, 500))
  await addInlineComment(view.container, 2, 'Keep this draft.')
  assert.match(view.container.querySelector('.inline-comment-editor [role="alert"]')?.textContent ?? '', /Temporary failure/)
  assert.match(sessionStorage.getItem(storageKey) ?? '', /Keep this draft/)
  await act(async () => button(view.container, 'Save comment').click())
  const payloads = fetch.mock.calls.map(([, init]) => JSON.parse(String((init as RequestInit).body)))
  assert.equal(payloads.length, 2)
  assert.deepEqual(payloads[0], payloads[1])
  assert.equal(sessionStorage.getItem(storageKey), null)
  view.unmount()
})

test('an active reviewer on an already-applied edit does not block human feedback', async () => {
  const view = await mount(panel({
    ...sample, status: 'applied',
    agentReviews: [{ id: 'check-1', name: 'adversarial', status: 'running' }],
  }))
  await addInlineComment(view.container, 2, 'Follow up.')
  assert.equal(button(view.container, 'Send feedback').disabled, false)
  view.unmount()
})

test('request changes needs a note and shows a server rejection', async () => {
  const view = await mount(panel(sample))
  const request = button(view.container, 'Request changes')
  assert.equal(request.disabled, true)
  const hint = view.container.querySelector(`#${request.getAttribute('aria-describedby')}`)
  assert.match(hint?.textContent ?? '', /Add a comment or general note/)

  await addInlineComment(view.container, 3, 'Needs work')
  assert.equal(button(view.container, 'Request changes').disabled, false)
  fetch.mockResolvedValueOnce(jsonResponse({ error: 'request_changes needs a comment' }, 400))
  await act(async () => button(view.container, 'Request changes').click())
  const alert = view.container.querySelector('.review-notes [role="alert"]')
  assert.equal(alert?.textContent, 'request_changes needs a comment')
  assert.match(view.container.textContent ?? '', /Needs work/, 'draft survives a rejected decision')
  view.unmount()
})

test('a stored draft is restored and malformed entries are dropped', async () => {
  sessionStorage.setItem(storageKey, JSON.stringify({
    comments: [{ id: 'kept', body: 'Restored note' }, { id: 'bad', body: 42 }],
    editor: { target: 'nowhere', body: 'x' },
  }))
  const view = await mount(panel(sample))
  const notes = view.container.querySelector('.review-notes-body')?.textContent ?? ''
  assert.match(notes, /Restored note/)
  assert.equal(view.container.querySelector('#review-note'), null)
  assert.equal(button(view.container, 'Send to agent').disabled, false)
  view.unmount()
})

test('notes are locked while a decision is in flight and only sent notes are cleared', async () => {
  let finish!: (response: Response) => void
  const view = await mount(panel(sample))
  await addInlineComment(view.container, 2, 'First')
  fetch.mockImplementationOnce(() => new Promise<Response>(resolve => { finish = resolve }))
  await act(async () => button(view.container, 'Approve with notes').click())

  const gutter = button(view.container, 'Comment on after line 3')
  assert.equal(gutter.getAttribute('aria-disabled'), 'true')
  await act(async () => gutter.click())
  assert.equal(view.container.querySelector('#review-note'), null, 'gutter does not open an editor')
  assert.equal(button(view.container, 'Add note').disabled, true)

  await act(async () => finish(new Response(null, { status: 204 })))
  assert.equal(button(view.container, 'Comment on after line 3').getAttribute('aria-disabled'), null)
  assert.doesNotMatch(view.container.querySelector('.review-notes-body')?.textContent ?? '', /notes\.txt:2/)
  view.unmount()
})

test('sending an inline draft uses its exact version and preserves an open identical sibling', async () => {
  const location = { path: 'notes.txt', side: 'new' as const, line: 2 }
  const notes = [
    { id: 'selected', version: 'stored-v1', body: 'Same question', ...location },
    { id: 'sibling', version: 'stored-v2', body: 'Same question', ...location },
  ]
  const earlier: Annotation = { id: 'earlier-note', sentDraftId: 'earlier-draft', author: 'human', body: 'Earlier question', deliveryStatus: 'uncertain' }
  const item = { ...sample, humanDrafts: notes, annotations: [earlier] }
  const completed = vi.fn()
  const view = await mount(panel(item, completed))
  assert.ok(!view.container.querySelector('.review-actions')?.textContent?.includes('Send to agent'))
  const cards = [...view.container.querySelectorAll('.inline-notes .annotation')]
  assert.equal(cards.length, 2)
  await act(async () => button(cards[1], 'Edit').click())
  const editor = view.container.querySelector<HTMLTextAreaElement>('#review-note')!
  await act(async () => changeField(editor, 'Sibling still open'))

  const receipt: Annotation = { ...location, id: 'posted-note', author: 'human', sentDraftId: 'selected', body: 'Same question', deliveryStatus: 'pending' }
  fetch.mockResolvedValueOnce(jsonResponse(receipt))
  await act(async () => button(cards[0], 'Send to agent').click())
  const [url, init] = fetch.mock.calls[0] as [string, RequestInit]
  assert.equal(url, '/api/reviews/review-1/draft-note/send')
  assert.deepEqual(JSON.parse(String(init.body)), { revision: 'rev-1', id: 'selected', version: 'stored-v1' })
  assert.equal(fetch.mock.calls.length, 1)
  assert.equal(completed.mock.calls.length, 0)
  assert.equal(editor.value, 'Sibling still open')
  assert.match(view.container.querySelector('.inline-notes')?.textContent ?? '', /Sent to agent.*Waiting for agent/)

  // A same-revision invalidation can race the POST response. Even a stale
  // saved-draft list must not bring back the card or close the other editor.
  const refreshed = { ...item, deliveryStatus: 'claim_only', annotations: [earlier, { ...receipt, deliveryStatus: 'delivered' }] }
  await view.rerender(panel(item))
  await view.rerender(panel(refreshed))
  assert.equal(view.container.querySelector<HTMLTextAreaElement>('#review-note')?.value, 'Sibling still open')
  assert.match(view.container.querySelector('.inline-notes')?.textContent ?? '', /Sent to agent.*Handed off to agent host/)
  assert.match(view.container.querySelector('.review-notes')?.textContent ?? '', /Earlier question.*Handoff unconfirmed/)
  assert.equal(view.container.querySelector('.review-header .delivery')?.textContent, 'Waiting for next prompt or resume')
  view.unmount()

  const reloaded = await mount(panel(refreshed))
  assert.equal(reloaded.container.querySelector<HTMLTextAreaElement>('#review-note')?.value, 'Sibling still open')
  await act(async () => button(reloaded.container, 'Cancel').click())
  assert.equal(reloaded.container.querySelectorAll('.inline-notes .annotation').length, 2)
  assert.equal([...reloaded.container.querySelectorAll('button')].filter(node => node.textContent === 'Send to agent').length, 1)
  reloaded.unmount()
})

test('a newly saved native general draft can be sent using the version from its save response', async () => {
  const view = await mount(panel(sample))
  await act(async () => button(view.container, 'Add note').click())
  const field = view.container.querySelector<HTMLTextAreaElement>('#review-note')!
  await act(async () => changeField(field, 'General question'))
  fetch.mockImplementationOnce(async (_url, init: RequestInit) => {
    const { id, comment } = JSON.parse(String(init.body))
    return jsonResponse({ draftSequence: 1, note: { id, ...comment, version: 'version-from-broker' } })
  })
  await act(async () => button(view.container, 'Add comment').click())
  const saved = JSON.parse(String((fetch.mock.calls[0][1] as RequestInit).body))
  const receipt: Annotation = { id: 'posted', sentDraftId: saved.id, body: 'General question', author: 'human', deliveryStatus: 'pending' }
  fetch.mockResolvedValueOnce(jsonResponse(receipt))
  await act(async () => button(view.container, 'Send to agent').click())
  assert.deepEqual(JSON.parse(String((fetch.mock.calls[1][1] as RequestInit).body)), {
    id: saved.id, revision: sample.revision, version: 'version-from-broker',
  })
  assert.match(view.container.querySelector('.review-notes')?.textContent ?? '', /Sent to agent.*General question.*Waiting for agent/)
  view.unmount()
})

test('same-revision refreshes and a send conflict reconcile the whole draft without closing a sibling editor', async () => {
  const sibling = { id: 'sibling', version: 's1', body: 'Sibling' }
  const initial = { ...sample, draftSequence: 1, humanDrafts: [{ id: 'selected', version: 'v1', body: 'Original question' }, sibling] }
  const updated = (seq: number, body: string) => ({ ...initial, draftSequence: seq,
    humanDrafts: [{ id: 'selected', version: `v${seq}`, body }, sibling] })
  const tabOnly = { id: 'tab-only', body: 'Unsynced tab draft' }
  sessionStorage.setItem(storageKey, JSON.stringify({ comments: [tabOnly], editor: null }))
  const refresh = vi.fn()
  const view = await mount(panel(initial, undefined, refresh))
  const card = (text: string) => {
    const found = [...view.container.querySelectorAll('.review-notes .annotation')].find(node => node.textContent?.includes(text))
    assert.ok(found, `no card containing ${text}`)
    return found
  }
  await act(async () => button(card('Sibling'), 'Edit').click())
  const editor = view.container.querySelector<HTMLTextAreaElement>('#review-note')!
  await act(async () => changeField(editor, 'Unsaved sibling edit'))
  await view.rerender(panel(updated(2, 'Changed by another tab'), undefined, refresh))
  fetch.mockResolvedValueOnce(jsonResponse({ error: 'This draft changed' }, 409))
  await act(async () => button(card('Changed by another tab'), 'Send to agent').click())
  assert.equal(refresh.mock.calls.length, 1)
  await view.rerender(panel(updated(3, 'Refetched question'), undefined, refresh))
  assert.equal(editor.value, 'Unsaved sibling edit')
  assert.deepEqual(JSON.parse(sessionStorage.getItem(storageKey)!).comments, [tabOnly])
  fetch.mockResolvedValueOnce(jsonResponse({ id: 'posted', sentDraftId: 'selected', author: 'human', body: 'Refetched question', deliveryStatus: 'pending' }))
  await act(async () => button(card('Refetched question'), 'Send to agent').click())
  assert.deepEqual(fetch.mock.calls.map(([, init]) => JSON.parse(String((init as RequestInit).body))), ['v2', 'v3'].map(version => ({
    revision: sample.revision, id: 'selected', version,
  })))
  assert.equal(editor.value, 'Unsaved sibling edit')
  assert.match(card('Unsynced tab draft').textContent ?? '', /Unsynced tab draft/)
  view.unmount()
})

for (const action of ['send', 'verdict'] as const) {
  test(`another tab's ${action} preserves a changed inline editor as one new draft`, async () => {
    const location = { path: 'notes.txt', side: 'new' as const, line: 2, endLine: 4 }
    const original = { ...location, id: 'selected', version: 'v1', body: 'Original question' }
    const sibling = { id: 'sibling', version: 's1', body: 'Saved sibling' }
    const tabOnly = { id: 'tab-only', body: 'Local sibling' }
    sessionStorage.setItem(storageKey, JSON.stringify({ comments: [tabOnly], editor: null }))
    const initial = { ...sample, draftSequence: 1, humanDrafts: [original, sibling] }
    const view = await mount(panel(initial))
    await act(async () => button(view.container.querySelector('.inline-notes')!, 'Edit').click())
    await act(async () => changeField(view.container.querySelector<HTMLTextAreaElement>('#review-note')!, 'Unsaved follow-up'))

    const posted: Annotation = { ...location, id: 'posted', sentDraftId: original.id, author: 'human', body: original.body,
      ...(action === 'send' ? { deliveryStatus: 'pending' } : {}) }
    const refetched: Review = { ...initial, draftSequence: 2, status: action === 'verdict' ? 'denied' : 'pending',
      humanDrafts: [sibling], annotations: [posted] }
    await view.rerender(panel(refetched))
    assert.equal(view.container.querySelector<HTMLTextAreaElement>('#review-note')?.value, 'Unsaved follow-up')
    assert.match(view.container.querySelector('#comment-composer-anchor')?.textContent ?? '', /After · Lines 2–4/)
    assert.deepEqual(JSON.parse(sessionStorage.getItem(storageKey)!).comments, [tabOnly])
    assert.equal(view.container.querySelectorAll('.inline-notes .annotation').length, 1)
    assert.equal(fetch.mock.calls.length, 0, 'refetch must not save or send the recovered text')
    view.unmount()

    const restored = await mount(panel(refetched))
    fetch.mockImplementationOnce(async (_url, init: RequestInit) => {
      const { id, comment } = JSON.parse(String(init.body))
      return jsonResponse({ draftSequence: 3, note: { id, ...comment, version: 'new-version' } })
    })
    await act(async () => button(restored.container, 'Add comment').click())
    const [url, init] = fetch.mock.calls[0] as [string, RequestInit]
    const { id, ...payload } = JSON.parse(String(init.body))
    assert.equal(url, '/api/reviews/review-1/draft-note')
    assert.ok(id && ![original.id, sibling.id, tabOnly.id].includes(id), 'the follow-up saves under a new ID')
    assert.deepEqual(payload, { revision: sample.revision, comment: { ...location, body: 'Unsaved follow-up' } })
    await restored.rerender(panel({ ...refetched, draftSequence: 3,
      humanDrafts: [sibling, { id, version: 'new-version', ...payload.comment }] }))
    const cards = [...restored.container.querySelectorAll('.inline-notes .annotation p')]
    assert.deepEqual(cards.map(card => card.textContent), ['Original question', 'Unsaved follow-up'])
    assert.match(restored.container.querySelector('.review-notes')?.textContent ?? '', /Local sibling.*Saved sibling/)
    assert.equal(restored.container.querySelector('#review-note'), null)
    assert.equal(fetch.mock.calls.length, 1)
    restored.unmount()
  })
}

for (const edited of [false, true]) {
  test(`another tab's sent receipt doesn't create a duplicate from ${edited ? 'already submitted edits' : 'an unchanged editor'}`, async () => {
    const original = { id: 'selected', version: 'old-version', body: 'Original text' }
    const initial = { ...sample, draftSequence: 1, humanDrafts: [original] }
    const view = await mount(panel(initial))
    await act(async () => button(view.container.querySelector('.review-notes')!, 'Edit').click())
    const posted: Annotation = { id: 'posted', sentDraftId: original.id, author: 'human', body: 'Newer saved text', deliveryStatus: 'delivered' }
    if (edited) await act(async () => changeField(view.container.querySelector<HTMLTextAreaElement>('#review-note')!, posted.body))
    await view.rerender(panel({ ...initial, draftSequence: 2, humanDrafts: [], annotations: [posted] }))
    assert.equal(view.container.querySelector('#review-note'), null)
    assert.equal(view.container.querySelectorAll('.review-notes .annotation').length, 1)
    assert.equal(sessionStorage.getItem(storageKey), null)
    assert.equal(fetch.mock.calls.length, 0)
    view.unmount()
  })
}

test('a locally acknowledged body and version survive stale snapshots until a newer one arrives', async () => {
  const old = { id: 'selected', version: 'v1', body: 'Original question' }
  const initial = { ...sample, draftSequence: 1, humanDrafts: [old] }
  const view = await mount(panel(initial))
  const notes = view.container.querySelector('.review-notes')!
  await act(async () => button(notes, 'Edit').click())
  await act(async () => changeField(view.container.querySelector<HTMLTextAreaElement>('#review-note')!, 'Locally acknowledged'))
  fetch.mockResolvedValueOnce(jsonResponse({ draftSequence: 2, note: { ...old, version: 'v2', body: 'Locally acknowledged' } }))
  await act(async () => button(notes, 'Save comment').click())
  await view.rerender(panel({ ...initial, humanDrafts: [{ ...old }] }))
  assert.match(notes.textContent ?? '', /Locally acknowledged/)
  assert.doesNotMatch(notes.textContent ?? '', /Original question/)
  fetch.mockResolvedValueOnce(jsonResponse({ error: 'Changed again' }, 409))
  await act(async () => button(notes, 'Send to agent').click())
  await view.rerender(panel({ ...initial, draftSequence: 3, humanDrafts: [{ ...old, version: 'v3', body: 'Latest broker version' }] }))
  await view.rerender(panel(initial))
  assert.match(notes.textContent ?? '', /Latest broker version/)
  fetch.mockResolvedValueOnce(jsonResponse({ error: 'Try again' }, 409))
  await act(async () => button(notes, 'Send to agent').click())
  assert.deepEqual(fetch.mock.calls.slice(1).map(([, init]) => JSON.parse(String((init as RequestInit).body)).version), ['v2', 'v3'])
  view.unmount()
})

for (const kind of ['local-change', 'github-pr'] as const) {
  test(`${kind} sends one tab-local general note and retries with the same draft identity`, async () => {
    const drafts = [
      { id: 'selected', body: 'Identical text' },
      { id: 'sibling', body: 'Identical text' },
    ]
    sessionStorage.setItem(storageKey, JSON.stringify({ comments: drafts, editor: null }))
    const item: Review = {
      ...sample, kind,
      ...(kind === 'github-pr' ? { pullRequest: { url: 'https://github.com/example/repo/pull/1', head: 'head', mergeBase: 'base', path: 'notes.txt', feedbackAllowed: true } } : {}),
    }
    const view = await mount(panel(item))
    const card = view.container.querySelector('.review-notes .annotation')!
    fetch.mockResolvedValueOnce(jsonResponse({ error: 'This draft changed. Check the note.' }, 409))
    await act(async () => button(card, 'Send to agent').click())
    assert.equal(card.querySelector('[role="alert"]')?.textContent, 'This draft changed. Check the note.')
    assert.deepEqual(JSON.parse(sessionStorage.getItem(storageKey)!).comments, drafts)
    const note: Annotation = { id: 'posted-note', author: 'human', sentDraftId: 'selected', body: 'Identical text', deliveryStatus: 'claim_only' }
    fetch.mockResolvedValueOnce(jsonResponse(note))
    await act(async () => button(card, 'Send to agent').click())
    const payloads = fetch.mock.calls.map(([, init]) => JSON.parse(String((init as RequestInit).body)))
    assert.deepEqual(payloads, [0, 1].map(() => ({ revision: sample.revision, id: 'selected', comment: { body: 'Identical text' } })))
    assert.deepEqual(JSON.parse(sessionStorage.getItem(storageKey)!).comments, [drafts[1]])
    assert.match(view.container.querySelector('.review-notes')?.textContent ?? '', /Waiting for next prompt or resume/)
    view.unmount()

    // Recover a stale tab-local draft even when the response was lost.
    sessionStorage.setItem(storageKey, JSON.stringify({ comments: drafts, editor: null }))
    const reloaded = await mount(panel({ ...item, annotations: [note] }))
    assert.deepEqual(JSON.parse(sessionStorage.getItem(storageKey)!).comments, [drafts[1]])
    assert.equal(reloaded.container.querySelectorAll('.review-notes .annotation').length, 2)
    assert.match(reloaded.container.querySelector('.review-notes')?.textContent ?? '', /Waiting for next prompt or resume/)
    reloaded.unmount()
  })
}

test('an expanded gap stays open after commenting inside it and focus lands on the first revealed line', async () => {
  const view = await mount(panel(sample))
  const gap = button(view.container, /Show 32 unchanged lines/)
  await act(async () => gap.click())
  assert.equal(document.activeElement?.getAttribute('aria-label'), 'Comment on after line 5')

  await addInlineComment(view.container, 20, 'Inside the gap')
  assert.equal(Array.from(view.container.querySelectorAll('.hunk-gap')).length, 0, 'no collapsed gap returns')
  view.unmount()
})

test('each block of code rows is one tab stop with arrow key movement', async () => {
  const view = await mount(panel(sample))
  const groups = view.container.querySelectorAll('[data-comment-group]')
  assert.equal(groups.length, 2)
  for (const group of groups) {
    const stops = group.querySelectorAll('button[tabindex="0"]')
    assert.equal(stops.length, 1)
    assert.match(stops[0].getAttribute('aria-label') ?? '', /^Comment on/)
  }
  const first = groups[0].querySelector<HTMLButtonElement>('button[tabindex="0"]')!
  first.focus()
  await act(async () => first.dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true })))
  const next = document.activeElement
  assert.notEqual(next, first)
  assert.equal(next?.getAttribute('tabindex'), '0')
  assert.equal(first.getAttribute('tabindex'), '-1')

  await act(async () => next?.dispatchEvent(new KeyboardEvent('keydown', { key: 'c', bubbles: true })))
  assert.ok(view.container.querySelector('#review-note'), 'C opens a comment on the focused line')
  view.unmount()
})
