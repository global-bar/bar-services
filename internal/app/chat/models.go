package chat

import "time"

type Message struct {
	RoomID string `json:"roomId" bson:"roomId"`
	SenderID string `json:"senderId" bson:"senderId"`
	Text string `json:"text" bson:"text"`
	CreatedAt time.Time `json:"createdAt" bson:"createdAt"`
}