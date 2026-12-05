import type { Poll, Question, Room, RoomState } from './types'

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...(init?.headers ?? {}) },
  })
  if (!res.ok) {
    let message = `${res.status} ${res.statusText}`
    try {
      const body = (await res.json()) as { error?: string }
      if (body?.error) message = body.error
    } catch {
      // Non-JSON error body; keep the status text.
    }
    throw new Error(message)
  }
  return (await res.json()) as T
}

export const api = {
  createRoom(title: string) {
    return request<Room>('/api/rooms', {
      method: 'POST',
      body: JSON.stringify({ title }),
    })
  },

  createPoll(roomId: string, question: string, options: string[]) {
    return request<Poll>(`/api/rooms/${encodeURIComponent(roomId)}/polls`, {
      method: 'POST',
      body: JSON.stringify({ question, options: options.map((label) => ({ label })) }),
    })
  },

  createQuestion(roomId: string, body: string) {
    return request<Question>(`/api/rooms/${encodeURIComponent(roomId)}/questions`, {
      method: 'POST',
      body: JSON.stringify({ body }),
    })
  },

  getState(roomId: string) {
    return request<RoomState>(`/api/rooms/${encodeURIComponent(roomId)}/state`)
  },

  exportUrl(roomId: string) {
    return `/api/rooms/${encodeURIComponent(roomId)}/export.csv`
  },
}
