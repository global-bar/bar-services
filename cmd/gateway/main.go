package main

import (
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
)

type User struct {
	ID string `json:"id"`
	Name string `json:"name" binding:"required"`
}

var (
	mu sync.RWMutex
	users = map[string]User{}
)

func main() {
	r := gin.Default()
	
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	v1 := r.Group("/api/v1")
	{
		v1.GET("/users", func(c *gin.Context) {
			mu.RLock()
			defer mu.RUnlock()

			out := make([]User, 0, len(users))
			for _, u := range users {
				out = append(out, u)
			}
			c.JSON(http.StatusOK, out)
		})

		v1.GET("/users/:id", func(c *gin.Context) {
			id := c.Param("id")
			mu.RLock()
			u, ok := users[id]
			mu.RUnlock()
			
			if !ok {
				c.JSON(http.StatusNotFound, gin.H{"error": "user not found"})
				return
			}
			c.JSON(http.StatusOK, u)		
		})

		v1.POST("/users/:id", func(c *gin.Context) {
			id := c.Param("id")

			var req User
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}

			mu.Lock()
			defer mu.Unlock()

			req.ID = id
			users[id] = req
			c.JSON(http.StatusCreated, req)
		})

		v1.PUT("/users/:id", func(c *gin.Context) {
			id := c.Param("id")

			var req User
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}

			req.ID = id
			users[id] = req
			c.JSON(http.StatusOK, req)
		})

		v1.DELETE("/users/:id", func(c *gin.Context) {
			id := c.Param("id")

			mu.Lock()
			defer mu.Unlock()

			if _, ok := users[id]; !ok {
				c.JSON(http.StatusNotFound, gin.H{"error": "user not found"})
				return
			}
			delete(users, id)
			c.Status(http.StatusNoContent)
		})
	}

	_ = r.Run(":8080")
}