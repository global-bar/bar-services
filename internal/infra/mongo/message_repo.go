package mongo

import (
	"context"

	"github.com/global-bar/bar-services/internal/app/chat"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type MessageRepo struct {
	coll *mongo.Collection
}

func NewMessageRepo(db *mongo.Database) *MessageRepo {
	return &MessageRepo{coll: db.Collection("messages"),}
}

func (r *MessageRepo) Insert(ctx context.Context, msg chat.Message) error {
	_, err := r.coll.InsertOne(ctx, msg)
	return err
}