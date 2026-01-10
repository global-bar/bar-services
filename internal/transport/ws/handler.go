package ws

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/global-bar/bar-services/internal/app/chat"
	"github.com/gorilla/websocket"
)

type Handler struct {
	upgrader websocket.Upgrader
	hub *Hub
	chatSvc *chat.Service
}

func NewHandler(hub *Hub, chatSvc *chat.Service) *Handler {
	return &Handler{
		hub: hub,
		chatSvc: chatSvc,
		upgrader: websocket.Upgrader{
			ReadBufferSize: 1024,
			WriteBufferSize: 1024,
			// only use true in dev environment
			CheckOrigin: func(r *http.Request) bool { return true },
		},
	}
}

type inbound struct {
	SenderId string `json:"senderId"`
	Text string `json:"text"`
}

type Client struct {
	conn *websocket.Conn
	send chan []byte
	roomID string
}

func (h *Handler) ServeWS(c *gin.Context) {
	roomID := c.Param("roomId")

	conn, err := h.upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}

	client := &Client{
		conn: conn,
		send: make(chan []byte, 32),
		roomID: roomID,
	}
	h.hub.Register(roomID, client)

	// writer
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		defer func() {
			_ = conn.Close()
		}()

		for { 
			select {
			case msg, ok := <-client.send:
				if !ok {
					_ = conn.WriteMessage(websocket.CloseMessage, []byte{})
				}
				_ = conn.WriteMessage(websocket.TextMessage, msg)
			case <-ticker.C:
				_ = conn.WriteControl(websocket.PingMessage, []byte("ping"), time.Now().Add(5*time.Second))
			}

		}
	}()

	// reader now gorutine
	defer func() {
		h.hub.Unregister(roomID, client)
		close(client.send)
		_ = conn.Close()
	}()

	for {
		var in inbound
		if err := conn.ReadJSON(&in); err != nil {
			return
		}

		saved, err := h.chatSvc.SaveMessage(c.Request.Context(), roomID, in.SenderId, in.Text)
		if err != nil {
			// you can use error handling if you need
			continue
		}
		
		// broadcase message successfully saved
		h.hub.Broadcase(roomID, saved)
	}
}