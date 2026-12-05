import { useState, type FormEvent } from 'react'
import { useStore } from '../store'

export default function QaPanel() {
  const questions = useStore((state) => state.questions)
  const upvote = useStore((state) => state.upvote)
  const addQuestion = useStore((state) => state.addQuestion)
  const [body, setBody] = useState('')

  const submit = async (event: FormEvent) => {
    event.preventDefault()
    const text = body.trim()
    if (!text) return
    await addQuestion(text)
    setBody('')
  }

  return (
    <section className="qa">
      <h2>Q&amp;A</h2>
      <form className="inline-form" onSubmit={submit}>
        <input
          value={body}
          onChange={(event) => setBody(event.target.value)}
          placeholder="Ask a question…"
        />
        <button type="submit" disabled={!body.trim()}>
          Ask
        </button>
      </form>

      {questions.length === 0 && <p className="muted">No questions yet.</p>}
      <ol className="questions">
        {questions.map((question) => (
          <li key={question.id} className="question">
            <button className="upvote" onClick={() => upvote(question.id)} title="Upvote">
              ▲ {question.upvotes}
            </button>
            <div>
              <p className="question-body">{question.body || question.id}</p>
              <p className="muted small">— {question.author}</p>
            </div>
          </li>
        ))}
      </ol>
    </section>
  )
}
