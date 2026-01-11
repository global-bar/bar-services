package main

import (
	"context"
	"log"

	"github.com/global-bar/bar-services/internal/app/chat"
	"github.com/global-bar/bar-services/internal/config"
	mongoinfra "github.com/global-bar/bar-services/internal/infra/mongo"
	httptransoport "github.com/global-bar/bar-services/internal/transport/http"
	wstransport "github.com/global-bar/bar-services/internal/transport/ws"
)

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	ctx := context.Background()
	mc, err := mongoinfra.NewClient(ctx, cfg.MongoURI)
	if err != nil {
		log.Fatal(err)
	}
	db := mc.Raw.Database(cfg.MongoDB)

	msgRepo := mongoinfra.NewMessageRepo(db)
	chatSvc := chat.NewService(msgRepo)

	hub := wstransport.NewHub()
	wsHandler := wstransport.NewHandler(hub, chatSvc)

	r := httptransoport.NewRouter(wsHandler)

	log.Printf("Starting server on port %s...", cfg.Port)
	log.Fatal(r.Run(":" + cfg.Port))
}