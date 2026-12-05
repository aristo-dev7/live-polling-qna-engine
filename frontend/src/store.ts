import { create, type StoreApi } from 'zustand'
import { api } from './api'
import type { Delta, Poll, Question, Room } from './types'

export type ConnectionStatus = 'idle' | 'connecting' | 'open' | 'closed'

interface StoreState {
  room: Room | null
  roomId: string | null
  polls: Poll[]
  questions: Question[]
  status: ConnectionStatus
  loading: boolean
  error: string | null

  createRoom: (title: string) => Promise<void>
  joinRoom: (roomId: string) => Promise<void>
  leaveRoom: () => void
  refresh: () => Promise<void>
  applyDelta: (delta: Delta) => void
  vote: (pollId: string, optionId: string) => void
  upvote: (questionId: string) => void
  addPoll: (question: string, options: string[]) => Promise<void>
  addQuestion: (body: string) => Promise<void>
  exportCsv: () => void
}

type SetState = StoreApi<StoreState>['setState']
type GetState = StoreApi<StoreState>['getState']

// One socket per page: the store owns it through these module-level handles.
let socket: WebSocket | null = null
let reconnectTimer: ReturnType<typeof setTimeout> | null = null
let reconnectAttempt = 0
let manualClose = false

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err)
}

function teardownSocket() {
  manualClose = true
  if (reconnectTimer) {
    clearTimeout(reconnectTimer)
    reconnectTimer = null
  }
  if (socket) {
    socket.onopen = null
    socket.onmessage = null
    socket.onclose = null
    socket.onerror = null
    socket.close()
    socket = null
  }
  reconnectAttempt = 0
}

function scheduleReconnect(roomId: string, set: SetState, get: GetState) {
  if (reconnectTimer || manualClose) return
  const delay = Math.min(500 * 2 ** reconnectAttempt, 8000)
  reconnectAttempt += 1
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null
    if (!manualClose) connect(roomId, set, get)
  }, delay)
}

function connect(roomId: string, set: SetState, get: GetState) {
  manualClose = false
  const scheme = window.location.protocol === 'https:' ? 'wss' : 'ws'
  const url = `${scheme}://${window.location.host}/ws/${encodeURIComponent(roomId)}`

  set({ status: 'connecting' })
  const ws = new WebSocket(url)
  socket = ws

  ws.onopen = () => {
    reconnectAttempt = 0
    set({ status: 'open' })
    // Resync after (re)connect: deltas are increments, so a snapshot avoids
    // drifting if anything was missed while disconnected.
    void get().refresh()
  }

  ws.onmessage = (event) => {
    try {
      const data = JSON.parse(event.data as string) as Delta
      if (data.type === 'delta') get().applyDelta(data)
    } catch {
      // Ignore malformed frames.
    }
  }

  ws.onclose = () => {
    if (socket === ws) socket = null
    set({ status: 'closed' })
    scheduleReconnect(roomId, set, get)
  }

  ws.onerror = () => {
    ws.close()
  }
}

function send(message: unknown, set: SetState) {
  if (!socket || socket.readyState !== WebSocket.OPEN) {
    set({ error: 'Not connected — reconnecting…' })
    return false
  }
  socket.send(JSON.stringify(message))
  return true
}

export const useStore = create<StoreState>((set, get) => ({
  room: null,
  roomId: null,
  polls: [],
  questions: [],
  status: 'idle',
  loading: false,
  error: null,

  createRoom: async (title) => {
    set({ error: null, loading: true })
    try {
      const room = await api.createRoom(title.trim())
      set({ loading: false })
      await get().joinRoom(room.id)
    } catch (err) {
      set({ loading: false, error: errorMessage(err) })
    }
  },

  joinRoom: async (roomId) => {
    const id = roomId.trim()
    if (!id) return
    teardownSocket()
    set({
      roomId: id,
      room: { id, title: '' },
      polls: [],
      questions: [],
      loading: true,
      error: null,
    })
    try {
      const state = await api.getState(id)
      set({ room: state.room, polls: state.polls, questions: state.questions, loading: false })
    } catch (err) {
      set({ loading: false, error: errorMessage(err), room: null, roomId: null })
      return
    }
    connect(id, set, get)
  },

  leaveRoom: () => {
    teardownSocket()
    set({ room: null, roomId: null, polls: [], questions: [], status: 'idle', error: null })
  },

  refresh: async () => {
    const id = get().roomId
    if (!id) return
    try {
      const state = await api.getState(id)
      set({ room: state.room, polls: state.polls, questions: state.questions })
    } catch (err) {
      set({ error: errorMessage(err) })
    }
  },

  applyDelta: (delta) => {
    set((state) => {
      const polls = state.polls.map((poll) => {
        const increments = delta.polls?.[poll.id]
        if (!increments) return poll
        return {
          ...poll,
          options: poll.options.map((option) => {
            const inc = increments[option.id]
            return inc ? { ...option, votes: option.votes + inc } : option
          }),
        }
      })

      const questions = state.questions
        .map((question) => {
          const inc = delta.questions?.[question.id]
          return inc ? { ...question, upvotes: question.upvotes + inc } : question
        })
        .sort((a, b) => b.upvotes - a.upvotes || a.id.localeCompare(b.id))

      return { polls, questions }
    })
  },

  vote: (pollId, optionId) => {
    send({ type: 'vote', poll_id: pollId, option_id: optionId }, set)
  },

  upvote: (questionId) => {
    send({ type: 'upvote_question', question_id: questionId }, set)
  },

  addPoll: async (question, options) => {
    const id = get().roomId
    if (!id) return
    try {
      await api.createPoll(id, question, options)
      await get().refresh()
    } catch (err) {
      set({ error: errorMessage(err) })
    }
  },

  addQuestion: async (body) => {
    const id = get().roomId
    if (!id) return
    try {
      await api.createQuestion(id, body)
      await get().refresh()
    } catch (err) {
      set({ error: errorMessage(err) })
    }
  },

  exportCsv: () => {
    const id = get().roomId
    if (!id) return
    const link = document.createElement('a')
    link.href = api.exportUrl(id)
    link.download = ''
    document.body.appendChild(link)
    link.click()
    link.remove()
  },
}))
