import { useState, type FormEvent } from 'react'
import { useStore } from '../store'

export default function NewPollForm() {
  const addPoll = useStore((state) => state.addPoll)
  const [question, setQuestion] = useState('')
  const [options, setOptions] = useState(['', ''])

  const update = (index: number, value: string) => {
    setOptions((prev) => prev.map((option, i) => (i === index ? value : option)))
  }

  const addOption = () => setOptions((prev) => [...prev, ''])

  const removeOption = (index: number) => {
    setOptions((prev) => (prev.length <= 2 ? prev : prev.filter((_, i) => i !== index)))
  }

  const submit = async (event: FormEvent) => {
    event.preventDefault()
    const text = question.trim()
    const labels = options.map((option) => option.trim()).filter(Boolean)
    if (!text || labels.length === 0) return
    await addPoll(text, labels)
    setQuestion('')
    setOptions(['', ''])
  }

  return (
    <form className="card new-poll" onSubmit={submit}>
      <h3>Create a poll</h3>
      <input
        value={question}
        onChange={(event) => setQuestion(event.target.value)}
        placeholder="Poll question"
      />
      {options.map((option, index) => (
        <div className="option-row" key={index}>
          <input
            value={option}
            onChange={(event) => update(index, event.target.value)}
            placeholder={`Option ${index + 1}`}
          />
          <button
            type="button"
            className="secondary"
            onClick={() => removeOption(index)}
            disabled={options.length <= 2}
            aria-label="Remove option"
          >
            ×
          </button>
        </div>
      ))}
      <div className="row">
        <button type="button" className="secondary" onClick={addOption}>
          + Option
        </button>
        <button type="submit" disabled={!question.trim()}>
          Create poll
        </button>
      </div>
    </form>
  )
}
