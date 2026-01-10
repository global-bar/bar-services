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

func (s *Service) SaveMessage(ctx context.Context, roomID, senderID, text string) (Message, error) {
	msg := Message{
		RoomID:    roomID,
		SenderID:  senderID,
		Text:      text,
		CreatedAt: time.Now().UTC(),
	}

	return msg, s.repo.Insert(ctx, msg)
}