package queue

import (
    "context"
    "fmt"
    "time"

    "github.com/segmentio/kafka-go"
)

type KafkaProducer struct {
    writer *kafka.Writer
}

func NewKafkaProducer(brokers []string) *KafkaProducer {
    return &KafkaProducer{
        writer: &kafka.Writer{
            Addr:         kafka.TCP(brokers...),
            Balancer:     &kafka.Hash{},
            RequiredAcks: kafka.RequireAll,
            Async:        false, 
        },
    }
}

func (p *KafkaProducer) Publish(ctx context.Context, topic string, msg Message) error {
    km := kafka.Message{
        Topic: topic,
        Key:   msg.Key,
        Value: msg.Value,
    }
    for k, v := range msg.Headers {
        km.Headers = append(km.Headers, kafka.Header{Key: k, Value: []byte(v)})
    }
    return p.writer.WriteMessages(ctx, km)
}

func (p *KafkaProducer) Close() error { return p.writer.Close() }

type KafkaConsumer struct {
    reader *kafka.Reader
}

func NewKafkaConsumer(brokers []string, topic, groupID string) *KafkaConsumer {
    return &KafkaConsumer{
        reader: kafka.NewReader(kafka.ReaderConfig{
            Brokers:        brokers,
            Topic:          topic,
            GroupID:        groupID,
            MinBytes:       1,
            MaxBytes:       10e6,
            CommitInterval: 0,
            StartOffset:    kafka.FirstOffset,
        }),
    }
}

func (c *KafkaConsumer) Consume(ctx context.Context, _ string, _ string, handler func(context.Context, Message) error) error {
    for {
        m, err := c.reader.FetchMessage(ctx)
        if err != nil {
            if ctx.Err() != nil {
                return nil
            }
            return fmt.Errorf("fetch: %w", err)
        }

        msg := Message{
            Key:     m.Key,
            Value:   m.Value,
            Headers: make(map[string]string, len(m.Headers)),
        }
        for _, h := range m.Headers {
            msg.Headers[h.Key] = string(h.Value)
        }

        if err := handler(ctx, msg); err != nil {
            select {
            case <-time.After(1 * time.Second):
            case <-ctx.Done():
                return nil
            }
            continue
        }

        if err := c.reader.CommitMessages(ctx, m); err != nil {
            return fmt.Errorf("commit: %w", err)
        }
    }
}

func (c *KafkaConsumer) Close() error { return c.reader.Close() }