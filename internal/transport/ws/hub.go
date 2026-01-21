package ws

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/global-bar/bar-services/internal/infra/kafka"
)

type Hub struct {
	mu         sync.RWMutex
	rooms      map[string]map[*Client]struct{}
	roomStates map[string]*RoomState

	// Kafka integration
	producer *kafka.Producer
	dedup    *kafka.DeduplicationCache
	podID    string
}

func NewHub(producer *kafka.Producer, podID string) *Hub {
	return &Hub{
		rooms:      make(map[string]map[*Client]struct{}),
		roomStates: make(map[string]*RoomState),
		producer:   producer,
		dedup:      kafka.NewDeduplicationCache(30 * time.Second),
		podID:      podID,
	}
}

// Register adds a client to a room (connection only, not joined yet)
func (h *Hub) Register(roomID string, c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.rooms[roomID] == nil {
		h.rooms[roomID] = make(map[*Client]struct{})
	}
	h.rooms[roomID][c] = struct{}{}
}

// Unregister removes a client from a room
func (h *Hub) Unregister(roomID string, c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.rooms[roomID] == nil {
		return
	}
	delete(h.rooms[roomID], c)
	if len(h.rooms[roomID]) == 0 {
		delete(h.rooms, roomID)
		delete(h.roomStates, roomID)
	}
}

// GetOrCreateRoomState returns the room state, creating it if necessary
func (h *Hub) GetOrCreateRoomState(roomID string) *RoomState {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.roomStates[roomID] == nil {
		h.roomStates[roomID] = NewRoomState()
	}
	return h.roomStates[roomID]
}

// GetRoomState returns the room state (nil if not found)
func (h *Hub) GetRoomState(roomID string) *RoomState {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.roomStates[roomID]
}

// Broadcast sends a message to all clients in a room
func (h *Hub) Broadcast(roomID string, v any) {
	b, _ := json.Marshal(v)

	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.rooms[roomID] {
		select {
		case c.send <- b:
		default:
			// drop if send queue is full
		}
	}
}

// Broadcase is deprecated, use Broadcast instead
// Kept for backwards compatibility
func (h *Hub) Broadcase(roomID string, v any) {
	h.Broadcast(roomID, v)
}

// BroadcastExcept sends a message to all clients except the specified one
func (h *Hub) BroadcastExcept(roomID string, v any, exclude *Client) {
	b, _ := json.Marshal(v)

	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.rooms[roomID] {
		if c == exclude {
			continue
		}
		select {
		case c.send <- b:
		default:
			// drop if send queue is full
		}
	}
}

// SendTo sends a message to a specific client
func (h *Hub) SendTo(c *Client, v any) {
	b, _ := json.Marshal(v)
	select {
	case c.send <- b:
	default:
		// drop if send queue is full
	}
}

// PublishAndBroadcast publishes to Kafka and broadcasts locally
// This is the new primary method for broadcasting messages
func (h *Hub) PublishAndBroadcast(ctx context.Context, roomID, eventID, messageType string, v any) error {
	// Marshal the message
	envelope, err := json.Marshal(v)
	if err != nil {
		return err
	}

	// Add to dedup cache BEFORE publishing (prevents receiving own message)
	if eventID != "" {
		h.dedup.Add(eventID)
	}

	// Publish to Kafka for cross-pod delivery
	if h.producer != nil {
		if err := h.producer.PublishRoomEvent(ctx, roomID, eventID, messageType, envelope); err != nil {
			log.Printf("Failed to publish to Kafka (continuing with local): %v", err)
			// Continue with local broadcast even if Kafka fails
		}
	}

	// Local broadcast for same-pod optimization
	h.BroadcastLocal(roomID, envelope)

	return nil
}

// BroadcastLocal broadcasts to local clients only (optimization)
func (h *Hub) BroadcastLocal(roomID string, data []byte) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	for c := range h.rooms[roomID] {
		select {
		case c.send <- data:
		default:
			// drop if send queue is full
		}
	}
}

// BroadcastFromKafka handles messages received from Kafka consumer
// This is called by the Kafka consumer for cross-pod messages
func (h *Hub) BroadcastFromKafka(ctx context.Context, event *kafka.RoomEvent) error {
	// Check deduplication (shouldn't be needed, but defensive)
	if event.EventID != "" && h.dedup.Contains(event.EventID) {
		log.Printf("Duplicate event from Kafka: eventId=%s", event.EventID)
		return nil
	}

	// Add to dedup cache
	if event.EventID != "" {
		h.dedup.Add(event.EventID)
	}

	// Broadcast to local clients
	h.BroadcastLocal(event.RoomID, event.Payload)

	log.Printf("Broadcasted from Kafka: roomId=%s eventId=%s type=%s",
		event.RoomID, event.EventID, event.MessageType)

	return nil
}

// Close cleans up resources
func (h *Hub) Close() {
	if h.dedup != nil {
		h.dedup.Close()
	}
}
