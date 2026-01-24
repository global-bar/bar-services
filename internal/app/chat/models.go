package chat

import "time"

type Message struct {
	ID          string    `json:"id" bson:"_id,omitempty"`
	RoomID      string    `json:"roomId" bson:"roomId"`
	EventID     string    `json:"eventId,omitempty" bson:"eventId,omitempty"`
	SenderID    string    `json:"senderId" bson:"senderId"`
	Text        string    `json:"text" bson:"text"`
	CreatedAt   time.Time `json:"createdAt" bson:"createdAt"`
	BubbleTtlMs int       `json:"bubbleTtlMs,omitempty" bson:"bubbleTtlMs,omitempty"`
}
