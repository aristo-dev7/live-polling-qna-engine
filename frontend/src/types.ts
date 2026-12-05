export interface Room {
  id: string
  title: string
}

export interface PollOption {
  id: string
  label: string
  position: number
  votes: number
}

export interface Poll {
  id: string
  question: string
  closed: boolean
  options: PollOption[]
}

export interface Question {
  id: string
  body: string
  author: string
  upvotes: number
}

export interface RoomState {
  room: Room
  polls: Poll[]
  questions: Question[]
}

export interface Delta {
  type: 'delta'
  room_id: string
  polls?: Record<string, Record<string, number>>
  questions?: Record<string, number>
  ts: number
  origin?: string
}
