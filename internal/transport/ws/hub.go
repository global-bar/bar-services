package ws

import (
	"encoding/json"
	"sync"
)

type Hub struct {
	mu         sync.RWMutex
	rooms      map[string]map[*Client]struct{}
	roomStates map[string]*RoomState
}

func NewHub() *Hub {
	return &Hub{
		rooms:      make(map[string]map[*Client]struct{}),
		roomStates: make(map[string]*RoomState),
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
