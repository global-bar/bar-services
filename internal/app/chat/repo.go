package chat

import "context"

type MessageRepository interface {
	Insert(ctx context.Context, msg Message) error
}

