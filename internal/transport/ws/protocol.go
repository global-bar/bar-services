package ws

import "encoding/json"

// Message types - Client → Server
const (
	TypeJoin       = "join"
	TypeMoveIntent = "move.intent"
	TypeChatSay    = "chat.say"
	TypePing       = "ping"
)

// Message types - Server → Client
const (
	TypeJoinAck     = "join.ack"
	TypeSnapshot    = "snapshot"
	TypeUserJoined  = "user.joined"
	TypeUserLeft    = "user.left"
	TypeUserMoved   = "user.moved"
	TypeChatMessage = "chat.message"
	TypeError       = "error"
	TypePong        = "pong"
)

// Error codes
const (
	ErrCodeUnknownType  = "UNKNOWN_TYPE"
	ErrCodeInvalidJSON  = "INVALID_JSON"
	ErrCodeRateLimit    = "RATE_LIMIT"
	ErrCodeNotJoined    = "NOT_JOINED"
	ErrCodeAlreadyJoind = "ALREADY_JOINED"
)

// Envelope is the common wrapper for all WebSocket messages
type Envelope struct {
	V       int             `json:"v"`
	Type    string          `json:"type"`
	EventID string          `json:"eventId,omitempty"`
	RoomID  string          `json:"roomId,omitempty"`
	UserID  string          `json:"userId,omitempty"`
	Seq     int64           `json:"seq,omitempty"`
	Ts      string          `json:"ts,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// ---- Client → Server payloads ----

type JoinPayload struct {
	Nickname string        `json:"nickname"`
	Avatar   AvatarPayload `json:"avatar"`
}

type AvatarPayload struct {
	Skin  string `json:"skin,omitempty"`
	Color string `json:"color,omitempty"`
}

type MoveIntentPayload struct {
	Keys       Keys  `json:"keys"`
	ClientTick int64 `json:"clientTick,omitempty"`
}

type Keys struct {
	Up    bool `json:"up"`
	Down  bool `json:"down"`
	Left  bool `json:"left"`
	Right bool `json:"right"`
}

type ChatSayPayload struct {
	Text        string `json:"text"`
	BubbleTtlMs int    `json:"bubbleTtlMs,omitempty"`
}

type PingPayload struct {
	Nonce int64 `json:"nonce"`
}

// ---- Server → Client payloads ----

type JoinAckPayload struct {
	UserID      string  `json:"userId"`
	TickRate    int     `json:"tickRate"`
	MoveLimitHz int     `json:"moveLimitHz"`
	ChatRadius  float64 `json:"chatRadius,omitempty"`
	World       World   `json:"world"`
}

type World struct {
	W int `json:"w"`
	H int `json:"h"`
}

type SnapshotPayload struct {
	You   UserState   `json:"you"`
	Users []UserState `json:"users"`
}

type UserState struct {
	UserID   string         `json:"userId"`
	Nickname string         `json:"nickname,omitempty"`
	X        float64        `json:"x"`
	Y        float64        `json:"y"`
	Avatar   *AvatarPayload `json:"avatar,omitempty"`
}

type UserJoinedPayload struct {
	User UserState `json:"user"`
}

type UserLeftPayload struct {
	UserID string `json:"userId"`
}

type UserMovedPayload struct {
	UserID     string  `json:"userId"`
	X          float64 `json:"x"`
	Y          float64 `json:"y"`
	ServerTick int64   `json:"serverTick,omitempty"`
}

type ChatMessagePayload struct {
	MessageID   string `json:"messageId"`
	FromUserID  string `json:"fromUserId"`
	Text        string `json:"text"`
	At          string `json:"at"`
	BubbleTtlMs int    `json:"bubbleTtlMs,omitempty"`
}

type ErrorPayload struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type PongPayload struct {
	Nonce int64 `json:"nonce"`
}
