package kafka

import (
	"encoding/json"
	"time"
)

// RoomEvent represents a message published to Kafka
// It wraps the WebSocket Envelope with metadata for cross-pod routing
type RoomEvent struct {
	// Metadata
	PodID     string    `json:"podId"`     // Source pod identifier
	EventID   string    `json:"eventId"`   // Unique event ID (from client or generated)
	RoomID    string    `json:"roomId"`    // Room identifier (used as partition key)
	Timestamp time.Time `json:"timestamp"` // Event timestamp

	// Message payload
	MessageType string          `json:"messageType"` // e.g., "chat.message", "user.joined"
	Payload     json.RawMessage `json:"payload"`     // Serialized Envelope
}

// NewRoomEvent creates a new room event from an envelope
func NewRoomEvent(podID, roomID, eventID, messageType string, envelope json.RawMessage) *RoomEvent {
	return &RoomEvent{
		PodID:       podID,
		EventID:     eventID,
		RoomID:      roomID,
		MessageType: messageType,
		Timestamp:   time.Now().UTC(),
		Payload:     envelope,
	}
}

// Marshal serializes the event to JSON
func (e *RoomEvent) Marshal() ([]byte, error) {
	return json.Marshal(e)
}

// UnmarshalRoomEvent deserializes a room event from JSON
func UnmarshalRoomEvent(data []byte) (*RoomEvent, error) {
	var event RoomEvent
	err := json.Unmarshal(data, &event)
	return &event, err
}
