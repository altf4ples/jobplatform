package queue

import "context"

type Message struct {
    Key     []byte
    Value   []byte
    Headers map[string]string
}

type Producer interface {
    Publish(ctx context.Context, topic string, msg Message) error
    Close() error
}

type Consumer interface {
    Consume(ctx context.Context, topic, groupID string, handler func(ctx context.Context, msg Message) error) error
    Close() error
}