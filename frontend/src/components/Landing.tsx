import { useState } from 'react'
import { useStore } from '../store'

export default function Landing() {
  const createRoom = useStore((state) => state.createRoom)
  const joinRoom = useStore((state) => state.joinRoom)
  const loading = useStore((state) => state.loading)
  const error = useStore((state) => state.error)

  const [title, setTitle] = useState('')
  const [roomId, setRoomId] = useState('')

  return (
    <main className="landing">
      <h1>Live Polling &amp; Q&amp;A</h1>
      <p className="muted">Create a room or join an existing one.</p>
      {error && <div className="error">{error}</div>}

      <section className="card">
        <h2>Create a room</h2>
        <form
          onSubmit={(event) => {
            event.preventDefault()
            void createRoom(title)
          }}
        >
          <input
            value={title}
            onChange={(event) => setTitle(event.target.value)}
            placeholder="Room title"
          />
          <button type="submit" disabled={loading}>
            Create
          </button>
        </form>
      </section>

      <section className="card">
        <h2>Join a room</h2>
        <form
          onSubmit={(event) => {
            event.preventDefault()
            void joinRoom(roomId)
          }}
        >
          <input
            value={roomId}
            onChange={(event) => setRoomId(event.target.value)}
            placeholder="Room ID"
          />
          <button type="submit" disabled={loading || !roomId.trim()}>
            Join
          </button>
        </form>
      </section>
    </main>
  )
}
