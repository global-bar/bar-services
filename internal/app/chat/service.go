package chat

import (
	"context"
	"time"
)

type Service struct {
	repo MessageRepository
}

func NewService(repo MessageRepository) *Service {
	return &Service{repo: repo}
}

func (s *Service) SaveMessage(ctx context.Context, roomID, senderID, text, eventID string, bubbleTtlMs int) (Message, error) {
	msg := Message{
		RoomID:      roomID,
		EventID:     eventID,
		SenderID:    senderID,
		Text:        text,
		CreatedAt:   time.Now().UTC(),
		BubbleTtlMs: bubbleTtlMs,
	}

	return s.repo.Insert(ctx, msg)
}
