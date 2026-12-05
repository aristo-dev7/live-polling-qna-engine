import { useStore } from '../store'
import type { Poll } from '../types'

export default function PollCard({ poll }: { poll: Poll }) {
  const vote = useStore((state) => state.vote)
  const total = poll.options.reduce((sum, option) => sum + option.votes, 0)

  return (
    <article className="card poll">
      <h3>{poll.question}</h3>
      <ul className="options">
        {poll.options.map((option) => {
          const pct = total > 0 ? (option.votes / total) * 100 : 0
          return (
            <li key={option.id}>
              <button
                className="option"
                onClick={() => vote(poll.id, option.id)}
                disabled={poll.closed}
              >
                <span className="option-fill" style={{ width: `${pct}%` }} />
                <span className="option-label">{option.label || option.id}</span>
                <span className="option-count">
                  {option.votes} · {pct.toFixed(0)}%
                </span>
              </button>
            </li>
          )
        })}
      </ul>
      <p className="muted small">{total} total votes</p>
    </article>
  )
}
