import { useCallback, useEffect, useMemo, useState } from 'react'
import type { Annotation, Comment, Location } from './review-api'
import type { Draft, Editor } from './review-inline-notes'

export interface DraftState {
  comments: Draft[]
  editor: Editor | null
}

export const emptyDraft: DraftState = { comments: [], editor: null }
const noDrafts: readonly Draft[] = []

export interface DraftChange {
  note?: Draft
  draftSequence: number
}

type Fields = Record<string, unknown>

const isObject = (value: unknown): value is Fields => typeof value === 'object' && value !== null && !Array.isArray(value)
const isLine = (value: unknown): value is number => Number.isSafeInteger(value) && (value as number) > 0
const optional = <T>(value: unknown, check: (value: unknown) => value is T) => value === undefined || check(value)
const isSide = (value: unknown): value is Location['side'] => value === 'old' || value === 'new'
const isString = (value: unknown): value is string => typeof value === 'string'
const isBoolean = (value: unknown): value is boolean => typeof value === 'boolean'

function isLocation(value: unknown): value is Location {
  return isObject(value) && isString(value.path) && value.path !== '' && isSide(value.side)
    && isLine(value.line) && Number.isSafeInteger(value.column)
}

function isComment(value: unknown): value is Fields & Comment {
  if (!isObject(value) || !isString(value.body) || !value.body.trim()) return false
  const anchored = value.path !== undefined || value.side !== undefined || value.line !== undefined
  if (!anchored) return value.endLine === undefined
  return isString(value.path) && value.path !== '' && isSide(value.side) && isLine(value.line)
    && optional(value.endLine, isLine) && (value.endLine === undefined || value.endLine >= value.line)
}

function isDraft(value: unknown): value is Draft {
  return isComment(value) && isString(value.id) && optional(value.version, isString)
}

function isEditor(value: unknown): value is Editor {
  return isObject(value) && isString(value.body) && (value.target === null || isLocation(value.target))
    && optional(value.endLine, isLine) && optional(value.id, isString) && optional(value.pivot, isLine)
    && optional(value.pickingEnd, isBoolean) && optional(value.original, isComment)
}

// Session storage is writable by any script on the origin and older builds.
export function parseDraft(text: string | null): DraftState {
  if (!text) return emptyDraft
  try {
    const value: unknown = JSON.parse(text)
    if (!isObject(value) || !Array.isArray(value.comments)) return emptyDraft
    return {
      comments: value.comments.filter(isDraft),
      editor: isEditor(value.editor) ? value.editor : null,
    }
  } catch {
    return emptyDraft
  }
}

export function draftStorageKey(id: string, revision: string) {
  return `reviewhatch:draft:${JSON.stringify([id, revision])}`
}

function readDraft(key: string): DraftState {
  try {
    return parseDraft(sessionStorage.getItem(key))
  } catch {
    // The current tab still holds drafts if browser storage is unavailable.
    return emptyDraft
  }
}

export function draftComment({ path, side, line, endLine, body }: Draft): Comment {
  return { path, side, line, endLine, body }
}

export function editorComment({ target, body, endLine }: Editor): Comment {
  return { body: body.trim(), ...(target ? {
    path: target.path, side: target.side, line: target.line, endLine: endLine === target.line ? undefined : endLine,
  } : {}) }
}

function sameComment(a: Comment, b: Comment): boolean {
  return a.body.trim() === b.body.trim() && a.path === b.path && a.side === b.side && a.line === b.line
    && (a.endLine ?? a.line) === (b.endLine ?? b.line)
}

function reconcileSentEditor(editor: Editor | null, sent: ReadonlyMap<string, Comment>, sentHere: ReadonlySet<string>): Editor | null {
  if (!editor?.id) return editor
  if (sentHere.has(editor.id)) return null
  const posted = sent.get(editor.id)
  if (!posted) return editor
  const current = editorComment(editor)
  if (!editor.original || !current.body || sameComment(current, editor.original) || sameComment(current, posted)) return null
  // Keep the edit, not its spent identity. Saving the new composer allocates a fresh draft ID.
  return { ...editor, id: undefined, original: undefined }
}

export function useReviewDraft(storageKey: string, savedComments: Draft[] | undefined, draftSequence: number,
  sent: ReadonlyMap<string, Comment>, receipts: readonly Annotation[]) {
  const incoming = useMemo(() => ({ comments: savedComments ?? noDrafts, draftSequence }), [savedComments, draftSequence])
  const [latest, setLatest] = useState(incoming)
  const snapshot = incoming.draftSequence >= latest.draftSequence ? incoming : latest
  const [localDraft, setDraft] = useState(() => readDraft(storageKey))
  const [acknowledged, setAcknowledged] = useState<ReadonlyMap<string, DraftChange>>(new Map())
  const [submitted, setSubmitted] = useState<ReadonlySet<string>>(new Set())
  const sentHere = useMemo(() => new Set([...submitted, ...receipts.flatMap(note => note.sentDraftId ? [note.sentDraftId] : [])]), [submitted, receipts])
  const consumed = useMemo(() => new Set([...sent.keys(), ...sentHere]), [sent, sentHere])

  useEffect(() => { setLatest(previous => incoming.draftSequence >= previous.draftSequence ? incoming : previous) }, [incoming])
  useEffect(() => {
    setAcknowledged(previous => {
      if (![...previous.values()].some(change => change.draftSequence <= snapshot.draftSequence)) return previous
      return new Map([...previous].filter(([, change]) => change.draftSequence > snapshot.draftSequence))
    })
  }, [snapshot.draftSequence])

  // Each acknowledgment replaces the whole note (or deletes it), but only
  // until a snapshot from the same or a later transaction catches up.
  const durable = useMemo(() => {
    const notes = new Map(snapshot.comments.map(note => [note.id, note]))
    for (const [id, change] of acknowledged) {
      if (change.draftSequence <= snapshot.draftSequence) continue
      if (change.note) notes.set(id, change.note)
      else notes.delete(id)
    }
    return notes
  }, [snapshot, acknowledged])
  const local = useMemo(() => {
    const editor = reconcileSentEditor(localDraft.editor, sent, sentHere)
    const comments = localDraft.comments.filter(note => !consumed.has(note.id) && !durable.has(note.id))
    if (editor === localDraft.editor && comments.length === localDraft.comments.length) return localDraft
    return { editor, comments }
  }, [localDraft, consumed, durable, sent, sentHere])
  const draft = useMemo(() => ({ ...local,
    comments: [...local.comments, ...[...durable.values()].filter(note => !consumed.has(note.id))],
  }), [local, consumed, durable])

  useEffect(() => {
    if (local !== localDraft) setDraft(previous => previous === localDraft ? local : previous)
  }, [local, localDraft])
  useEffect(() => {
    try {
      if (local.comments.length > 0 || local.editor !== null) sessionStorage.setItem(storageKey, JSON.stringify(local))
      else sessionStorage.removeItem(storageKey)
    } catch {
      // Browser storage is optional. Drafts survive live refreshes in memory.
    }
  }, [local, storageKey])
  // A decision may navigate away before the effect above sees the empty draft.
  const forget = useCallback(() => {
    try {
      sessionStorage.removeItem(storageKey)
    } catch {
      // Browser storage is optional.
    }
  }, [storageKey])
  const acknowledge = useCallback((id: string, change: DraftChange) => {
    setAcknowledged(previous => (previous.get(id)?.draftSequence ?? -1) > change.draftSequence ? previous : new Map(previous).set(id, change))
    setDraft(previous => ({ ...previous, comments: previous.comments.filter(note => note.id !== id) }))
  }, [])
  const consume = useCallback((notes: readonly Draft[]) => {
    setSubmitted(previous => new Set([...previous, ...notes.map(note => note.id)]))
  }, [])
  return [draft, setDraft, forget, acknowledge, consume] as const
}
