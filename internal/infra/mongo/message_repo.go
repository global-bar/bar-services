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
	return &MessageRepo{coll: db.Collection("messages")}
}

func (r *MessageRepo) Insert(ctx context.Context, msg chat.Message) (chat.Message, error) {
	result, err := r.coll.InsertOne(ctx, msg)
	if err != nil {
		return msg, err
	}

	// Set the ID from MongoDB's inserted ID
	if oid, ok := result.InsertedID.(interface{ Hex() string }); ok {
		msg.ID = oid.Hex()
	}

	return msg, nil
}
