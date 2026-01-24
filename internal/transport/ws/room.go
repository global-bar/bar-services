package ws

import (
	"crypto/rand"
	"math/big"
	"sync"
	"sync/atomic"
)

// Default server configuration
const (
	DefaultTickRate    = 20
	DefaultMoveLimitHz = 15
	DefaultWorldWidth  = 960
	DefaultWorldHeight = 540
	DefaultChatRadius  = 6.0
)

// RoomState manages the state of all users in a room
type RoomState struct {
	mu      sync.RWMutex
	users   map[string]*UserState // userId -> state
	clients map[string]*Client    // userId -> client
	seq     int64
	world   World
}

// NewRoomState creates a new room state with default configuration
func NewRoomState() *RoomState {
	return &RoomState{
		users:   make(map[string]*UserState),
		clients: make(map[string]*Client),
		seq:     0,
		world: World{
			W: DefaultWorldWidth,
			H: DefaultWorldHeight,
		},
	}
}

// NextSeq returns the next sequence number for this room
func (r *RoomState) NextSeq() int64 {
	return atomic.AddInt64(&r.seq, 1)
}

// secureRandomInt generates a cryptographically secure random integer in [0, max)
func secureRandomInt(max int) int {
	if max <= 0 {
		return 0
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(max)))
	if err != nil {
		// Fallback to 0 if crypto/rand fails (should be extremely rare)
		return 0
	}
	return int(n.Int64())
}

// AddUser adds a user to the room and returns their initial state
func (r *RoomState) AddUser(userID, nickname string, avatar *AvatarPayload, client *Client) *UserState {
	r.mu.Lock()
	defer r.mu.Unlock()

	// TODO: Implement proper spawn position logic
	// For now, random position within world bounds
	x := float64(secureRandomInt(r.world.W-20) + 10)
	y := float64(secureRandomInt(r.world.H-20) + 10)

	state := &UserState{
		UserID:   userID,
		Nickname: nickname,
		X:        x,
		Y:        y,
		Avatar:   avatar,
	}

	r.users[userID] = state
	r.clients[userID] = client

	return state
}

// RemoveUser removes a user from the room
func (r *RoomState) RemoveUser(userID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.users, userID)
	delete(r.clients, userID)
}

// GetUser returns a user's state (nil if not found)
func (r *RoomState) GetUser(userID string) *UserState {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.users[userID]
}

// GetClient returns a user's client connection (nil if not found)
func (r *RoomState) GetClient(userID string) *Client {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.clients[userID]
}

// GetAllUsers returns a copy of all user states
func (r *RoomState) GetAllUsers() []UserState {
	r.mu.RLock()
	defer r.mu.RUnlock()

	users := make([]UserState, 0, len(r.users))
	for _, u := range r.users {
		users = append(users, *u)
	}
	return users
}

// GetOtherUsers returns all users except the specified one
func (r *RoomState) GetOtherUsers(excludeUserID string) []UserState {
	r.mu.RLock()
	defer r.mu.RUnlock()

	users := make([]UserState, 0, len(r.users)-1)
	for id, u := range r.users {
		if id != excludeUserID {
			users = append(users, *u)
		}
	}
	return users
}

// UpdatePosition updates a user's position
// TODO: Add collision detection, boundary checks, speed limits
func (r *RoomState) UpdatePosition(userID string, keys Keys) *UserState {
	r.mu.Lock()
	defer r.mu.Unlock()

	user, ok := r.users[userID]
	if !ok {
		return nil
	}

	// TODO: Implement proper physics/movement logic
	// - Calculate velocity based on keys
	// - Apply speed limits
	// - Check wall collisions
	// - Check world boundary

	const speed = 6.0
	if keys.Up {
		user.Y -= speed
	}
	if keys.Down {
		user.Y += speed
	}
	if keys.Left {
		user.X -= speed
	}
	if keys.Right {
		user.X += speed
	}

	// Basic boundary clamping
	if user.X < 0 {
		user.X = 0
	}
	if user.X > float64(r.world.W) {
		user.X = float64(r.world.W)
	}
	if user.Y < 0 {
		user.Y = 0
	}
	if user.Y > float64(r.world.H) {
		user.Y = float64(r.world.H)
	}

	return user
}

// GetWorld returns the world configuration
func (r *RoomState) GetWorld() World {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.world
}

// UserCount returns the number of users in the room
func (r *RoomState) UserCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.users)
}
