package kafkax

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"google.golang.org/protobuf/proto"
)

type Producer struct {
	p     *kafka.Producer
	topic string
	log   *slog.Logger
}

func NewProducer(brokers, topic string, log *slog.Logger) (*Producer, error) {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":  brokers,
		"acks":               "all",
		"enable.idempotence": true,
		"retries":            10,
		"retry.backoff.ms":   200,
		"message.timeout.ms": 30000,
		"compression.type":   "lz4",
	})
	if err != nil {
		return nil, fmt.Errorf("kafka.NewProducer: %w", err)
	}
	prod := &Producer{p: p, topic: topic, log: log}
	go prod.drainDeliveryReports()
	return prod, nil
}

func (p *Producer) Publish(key string, msg proto.Message, eventID, eventType string, ts time.Time) error {
	payload, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("proto.Marshal: %w", err)
	}
	deliveryCh := make(chan kafka.Event, 1)
	err = p.p.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &p.topic, Partition: kafka.PartitionAny},
		Key:            []byte(key),
		Value:          payload,
		Timestamp:      ts,
	}, deliveryCh)
	if err != nil {
		return fmt.Errorf("kafka.Produce: %w", err)
	}
	select {
	case e := <-deliveryCh:
		m := e.(*kafka.Message)
		if m.TopicPartition.Error != nil {
			return fmt.Errorf("delivery: %w", m.TopicPartition.Error)
		}
		p.log.Info("event published",
			"event_id", eventID,
			"event_type", eventType,
			"partition", int(m.TopicPartition.Partition),
			"offset", int64(m.TopicPartition.Offset),
			"ts", ts.UTC().Format(time.RFC3339Nano),
		)
		return nil
	case <-time.After(35 * time.Second):
		return fmt.Errorf("publish timeout")
	}
}

func (p *Producer) drainDeliveryReports() {
	for e := range p.p.Events() {
		if ev, ok := e.(kafka.Error); ok {
			p.log.Error("kafka error", "err", ev.Error())
		}
	}
}

func (p *Producer) Close() {
	p.p.Flush(15000)
	p.p.Close()
}
