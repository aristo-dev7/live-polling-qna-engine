// Package keys centralises the Redis key and channel names shared by the
// websocket hot path, the fan-out publisher and the write-behind flusher.
package keys

const (
	// DirtyPolls is the set of poll IDs with unflushed vote deltas.
	DirtyPolls = "dirty:polls"
	// DirtyQuestions is the set of question IDs with unflushed upvote deltas.
	DirtyQuestions = "dirty:questions"
)

// RoomState holds the serialised snapshot of a room (polls + questions).
func RoomState(roomID string) string { return "room:" + roomID + ":state" }

// PollCounts is a hash of option ID -> vote count for one poll.
func PollCounts(pollID string) string { return "poll:" + pollID + ":counts" }

// PollRoom maps a poll ID to its room ID so the write-behind flusher can
// create the parent rows before upserting option counters.
func PollRoom(pollID string) string { return "poll:" + pollID + ":room" }

// RoomUpvotes is a hash of question ID -> upvote count for one room.
func RoomUpvotes(roomID string) string { return "room:" + roomID + ":upvotes" }

// QuestionRoom maps a question ID to its room ID so the write-behind flusher
// can locate the room-scoped upvote counter.
func QuestionRoom(questionID string) string { return "question:" + questionID + ":room" }

// DeltaChannel is the Pub/Sub channel carrying batched deltas for a room.
func DeltaChannel(roomID string) string { return "room:" + roomID + ":delta" }

// DeltaPattern matches every room's delta channel.
const DeltaPattern = "room:*:delta"

// RoomPresence tracks the connected client count for a room.
func RoomPresence(roomID string) string { return "room:" + roomID + ":clients" }
