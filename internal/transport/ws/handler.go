package ws

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/global-bar/bar-services/internal/app/chat"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

type Handler struct {
	upgrader websocket.Upgrader
	hub      *Hub
	chatSvc  *chat.Service
}

func NewHandler(hub *Hub, chatSvc *chat.Service) *Handler {
	return &Handler{
		hub:     hub,
		chatSvc: chatSvc,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
			// only use true in dev environment
			CheckOrigin: func(r *http.Request) bool { return true },
		},
	}
}

type Client struct {
	conn   *websocket.Conn
	send   chan []byte
	roomID string
	userID string // set after join
	joined bool   // true after successful join
}

func (h *Handler) ServeWS(c *gin.Context) {
	roomID := c.Param("roomId")

	conn, err := h.upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}

	client := &Client{
		conn:   conn,
		send:   make(chan []byte, 32),
		roomID: roomID,
	}
	h.hub.Register(roomID, client)

	// writer goroutine
	go h.writeLoop(client)

	// reader (blocking in this goroutine)
	h.readLoop(c, client)
}

func (h *Handler) writeLoop(client *Client) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	defer func() {
		_ = client.conn.Close()
	}()

	for {
		select {
		case msg, ok := <-client.send:
			if !ok {
				_ = client.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			_ = client.conn.WriteMessage(websocket.TextMessage, msg)
		case <-ticker.C:
			_ = client.conn.WriteControl(websocket.PingMessage, []byte("ping"), time.Now().Add(5*time.Second))
		}
	}
}

func (h *Handler) readLoop(c *gin.Context, client *Client) {
	defer func() {
		// Handle user leaving
		if client.joined && client.userID != "" {
			h.handleLeave(client)
		}
		h.hub.Unregister(client.roomID, client)
		close(client.send)
		_ = client.conn.Close()
	}()

	for {
		var env Envelope
		if err := client.conn.ReadJSON(&env); err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("websocket error: %v", err)
			}
			return
		}

		h.routeMessage(c, client, &env)
	}
}

func (h *Handler) routeMessage(c *gin.Context, client *Client, env *Envelope) {
	switch env.Type {
	case TypeJoin:
		h.handleJoin(client, env)
	case TypeMoveIntent:
		h.handleMoveIntent(client, env)
	case TypeChatSay:
		h.handleChatSay(c, client, env)
	case TypePing:
		h.handlePing(client, env)
	default:
		h.sendError(client, ErrCodeUnknownType, "unknown message type: "+env.Type)
	}
}

// handleJoin processes a join request and sends join.ack + snapshot
func (h *Handler) handleJoin(client *Client, env *Envelope) {
	if client.joined {
		h.sendError(client, ErrCodeAlreadyJoind, "already joined")
		return
	}

	var payload JoinPayload
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		h.sendError(client, ErrCodeInvalidJSON, "invalid join payload")
		return
	}

	// Guest mode: server generates userId
	// TODO: Implement JWT authentication for non-guest users
	userID := uuid.New().String()

	roomState := h.hub.GetOrCreateRoomState(client.roomID)

	// Add user to room state
	var avatar *AvatarPayload
	if payload.Avatar.Skin != "" || payload.Avatar.Color != "" {
		avatar = &payload.Avatar
	}
	userState := roomState.AddUser(userID, payload.Nickname, avatar, client)

	// Update client
	client.userID = userID
	client.joined = true

	// Send join.ack
	h.hub.SendTo(client, Envelope{
		V:      1,
		Type:   TypeJoinAck,
		Seq:    roomState.NextSeq(),
		RoomID: client.roomID,
		Payload: mustMarshal(JoinAckPayload{
			UserID:      userID,
			TickRate:    DefaultTickRate,
			MoveLimitHz: DefaultMoveLimitHz,
			ChatRadius:  DefaultChatRadius,
			World:       roomState.GetWorld(),
		}),
	})

	// Send snapshot
	h.hub.SendTo(client, Envelope{
		V:      1,
		Type:   TypeSnapshot,
		Seq:    roomState.NextSeq(),
		RoomID: client.roomID,
		Payload: mustMarshal(SnapshotPayload{
			You:   *userState,
			Users: roomState.GetOtherUsers(userID),
		}),
	})

	// Broadcast user.joined to others via Kafka
	eventID := uuid.New().String()
	envelope := Envelope{
		V:       1,
		Type:    TypeUserJoined,
		Seq:     roomState.NextSeq(),
		RoomID:  client.roomID,
		EventID: eventID,
		Payload: mustMarshal(UserJoinedPayload{
			User: *userState,
		}),
	}

	// Note: PublishAndBroadcast sends to ALL clients (including sender)
	// Client-side should filter out its own userID if needed
	if err := h.hub.PublishAndBroadcast(context.Background(), client.roomID, eventID, TypeUserJoined, envelope); err != nil {
		log.Printf("Failed to broadcast user.joined: %v", err)
	}
}

// handleLeave broadcasts user.left when a client disconnects
func (h *Handler) handleLeave(client *Client) {
	roomState := h.hub.GetRoomState(client.roomID)
	if roomState == nil {
		return
	}

	roomState.RemoveUser(client.userID)

	eventID := uuid.New().String()
	envelope := Envelope{
		V:       1,
		Type:    TypeUserLeft,
		Seq:     roomState.NextSeq(),
		RoomID:  client.roomID,
		EventID: eventID,
		Payload: mustMarshal(UserLeftPayload{
			UserID: client.userID,
		}),
	}

	if err := h.hub.PublishAndBroadcast(context.Background(), client.roomID, eventID, TypeUserLeft, envelope); err != nil {
		log.Printf("Failed to broadcast user.left: %v", err)
	}
}

// handleMoveIntent processes movement intent and broadcasts user.moved
func (h *Handler) handleMoveIntent(client *Client, env *Envelope) {
	if !client.joined {
		h.sendError(client, ErrCodeNotJoined, "must join first")
		return
	}

	var payload MoveIntentPayload
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		h.sendError(client, ErrCodeInvalidJSON, "invalid move payload")
		return
	}

	roomState := h.hub.GetRoomState(client.roomID)
	if roomState == nil {
		return
	}

	// TODO: Implement rate limiting (moveLimitHz)
	// TODO: Implement server tick loop for batched position updates

	// Update position
	userState := roomState.UpdatePosition(client.userID, payload.Keys)
	if userState == nil {
		return
	}

	// Broadcast user.moved to all clients via Kafka
	eventID := uuid.New().String()
	envelope := Envelope{
		V:       1,
		Type:    TypeUserMoved,
		Seq:     roomState.NextSeq(),
		RoomID:  client.roomID,
		EventID: eventID,
		Payload: mustMarshal(UserMovedPayload{
			UserID: client.userID,
			X:      userState.X,
			Y:      userState.Y,
			// TODO: Add serverTick from tick loop
		}),
	}

	if err := h.hub.PublishAndBroadcast(context.Background(), client.roomID, eventID, TypeUserMoved, envelope); err != nil {
		log.Printf("Failed to broadcast user.moved: %v", err)
	}
}

// handleChatSay processes chat message and broadcasts chat.message
func (h *Handler) handleChatSay(c *gin.Context, client *Client, env *Envelope) {
	if !client.joined {
		h.sendError(client, ErrCodeNotJoined, "must join first")
		return
	}

	var payload ChatSayPayload
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		h.sendError(client, ErrCodeInvalidJSON, "invalid chat payload")
		return
	}

	roomState := h.hub.GetRoomState(client.roomID)
	if roomState == nil {
		return
	}

	// Save to MongoDB
	saved, err := h.chatSvc.SaveMessage(c.Request.Context(), client.roomID, client.userID, payload.Text, env.EventID, payload.BubbleTtlMs)
	if err != nil {
		log.Printf("failed to save message: %v", err)
		// Continue anyway - chat is more important than persistence
	}

	// Broadcast chat.message via Kafka (use client's EventID)
	envelope := Envelope{
		V:       1,
		Type:    TypeChatMessage,
		Seq:     roomState.NextSeq(),
		RoomID:  client.roomID,
		EventID: env.EventID, // Use client-provided EventID
		Payload: mustMarshal(ChatMessagePayload{
			MessageID:   saved.ID,
			FromUserID:  client.userID,
			Text:        payload.Text,
			At:          saved.CreatedAt.Format(time.RFC3339Nano),
			BubbleTtlMs: payload.BubbleTtlMs,
		}),
	}

	if err := h.hub.PublishAndBroadcast(c.Request.Context(), client.roomID, env.EventID, TypeChatMessage, envelope); err != nil {
		log.Printf("Failed to broadcast chat.message: %v", err)
	}
}

// handlePing responds with pong
func (h *Handler) handlePing(client *Client, env *Envelope) {
	var payload PingPayload
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		h.sendError(client, ErrCodeInvalidJSON, "invalid ping payload")
		return
	}

	h.hub.SendTo(client, Envelope{
		V:       1,
		Type:    TypePong,
		Payload: mustMarshal(PongPayload(payload)),
	})
}

// sendError sends an error message to the client
func (h *Handler) sendError(client *Client, code, message string) {
	roomState := h.hub.GetRoomState(client.roomID)
	var seq int64
	if roomState != nil {
		seq = roomState.NextSeq()
	}

	h.hub.SendTo(client, Envelope{
		V:    1,
		Type: TypeError,
		Seq:  seq,
		Payload: mustMarshal(ErrorPayload{
			Code:    code,
			Message: message,
		}),
	})
}

// mustMarshal marshals v to JSON, panics on error (should never happen with valid structs)
func mustMarshal(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
