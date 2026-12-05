import { useStore } from './store'
import Landing from './components/Landing'
import RoomView from './components/RoomView'

export default function App() {
  const roomId = useStore((state) => state.roomId)
  return <div className="app">{roomId ? <RoomView /> : <Landing />}</div>
}
