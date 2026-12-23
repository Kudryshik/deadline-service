package deadlines

import (
	"context"
	"errors"
	"log"
	"time"

	"deadline-service/internal/events"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

// При недоступной Kafka события остаются в БД и будут отправлены позже.
func (s *Service) Publish(ctx context.Context, broker string) {
	writer := &kafka.Writer{Addr: kafka.TCP(broker), Topic: events.Topic,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, WriteTimeout: 5 * time.Second,
		BatchTimeout: 100 * time.Millisecond}
	defer writer.Close()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		for {
			sent, err := s.publishOne(ctx, writer)
			if err != nil {
				log.Printf("Kafka publish: %v", err)
				break
			}
			if !sent {
				break
			}
		}
	}
}

func (s *Service) publishOne(ctx context.Context, w *kafka.Writer) (bool, error) {
	tx, err := s.App.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var id int64
	var key string
	var payload []byte
	err = tx.QueryRow(ctx, "SELECT id,deadline_id,payload FROM outbox ORDER BY id LIMIT 1 FOR UPDATE").Scan(&id, &key, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err = w.WriteMessages(ctx, kafka.Message{Key: []byte(key), Value: payload}); err != nil {
		return false, err
	}
	if _, err = tx.Exec(ctx, "DELETE FROM outbox WHERE id=$1", id); err != nil {
		return false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	log.Printf("Kafka event sent: %s", key)
	return true, nil
}
