package http

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/global-bar/bar-services/internal/transport/ws"
)

func NewRouter(wsHandler *ws.Handler) *gin.Engine {
	r := gin.New()
	r.Use(gin.Logger(), gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})


	r.GET("/ws/rooms/:roomId", wsHandler.ServeWS)

	return r
}