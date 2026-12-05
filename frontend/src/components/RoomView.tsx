import { useStore } from '../store'
import NewPollForm from './NewPollForm'
import PollCard from './PollCard'
import QaPanel from './QaPanel'

const statusLabel: Record<string, string> = {
  idle: 'idle',
  connecting: 'connecting…',
  open: 'live',
  closed: 'reconnecting…',
}

export default function RoomView() {
  const room = useStore((state) => state.room)
  const polls = useStore((state) => state.polls)
  const status = useStore((state) => state.status)
  const error = useStore((state) => state.error)
  const leaveRoom = useStore((state) => state.leaveRoom)
  const exportCsv = useStore((state) => state.exportCsv)

  const copyRoom = () => {
    if (room) void navigator.clipboard?.writeText(room.id)
  }

  return (
    <main className="room">
      <header className="room-header">
        <div>
          <h1>{room?.title || 'Room'}</h1>
          <button className="link" onClick={copyRoom} title="Copy room ID">
            {room?.id}
          </button>
        </div>
        <div className="actions">
          <span className={`badge badge-${status}`}>{statusLabel[status] ?? status}</span>
          <button onClick={exportCsv}>Download CSV</button>
          <button className="secondary" onClick={leaveRoom}>
            Leave
          </button>
        </div>
      </header>

      {error && <div className="error">{error}</div>}

      <div className="grid">
        <section className="polls">
          <h2>Polls</h2>
          {polls.length === 0 && <p className="muted">No polls yet.</p>}
          {polls.map((poll) => (
            <PollCard key={poll.id} poll={poll} />
          ))}
          <NewPollForm />
        </section>

        <QaPanel />
      </div>
    </main>
  )
}
