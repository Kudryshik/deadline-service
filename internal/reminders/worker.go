package reminders

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"deadline-service/internal/events"
	"github.com/segmentio/kafka-go"
)

func (s *Service) Consume(ctx context.Context, broker string) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: events.Topic, GroupID: "reminders", MinBytes: 1, MaxBytes: 1e6,
	})
	defer reader.Close()
	for ctx.Err() == nil {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("Kafka fetch: %v", err)
				pause(ctx)
			}
			continue
		}
		var event events.Deadline
		if err = json.Unmarshal(msg.Value, &event); err != nil || event.ID == "" || event.UserID == "" || event.Version < 1 || event.DueAt.IsZero() {
			log.Printf("invalid Kafka message, offset %d", msg.Offset)
		} else {
			// Не подтверждаем сообщение, пока оно не обработано БД.
			for ctx.Err() == nil {
				if err = s.apply(ctx, event); err == nil {
					break
				}
				log.Printf("Kafka event processing: %v", err)
				pause(ctx)
			}
		}
		for ctx.Err() == nil {
			if err = reader.CommitMessages(ctx, msg); err == nil {
				break
			}
			log.Printf("Kafka commit: %v", err)
			pause(ctx)
		}
	}
}

func pause(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
	}
}

func (s *Service) apply(ctx context.Context, e events.Deadline) error {
	remindAt := e.DueAt.Add(-time.Duration(e.RemindBeforeMinutes) * time.Minute)
	state := "pending"
	if e.Completed || e.Deleted {
		state = "cancelled"
	}
	// Оставляем уже отправленное уведомление при выполнении/удалении задачи.
	// Новые версии с новым временем создают новое расписание.
	_, err := s.App.DB.Exec(ctx, `INSERT INTO reminders(deadline_id,user_id,title,remind_at,status,version)
 VALUES($1,$2,$3,$4,$5,$6)
 ON CONFLICT(deadline_id) DO UPDATE SET
 title=EXCLUDED.title, remind_at=EXCLUDED.remind_at, version=EXCLUDED.version,
 status=CASE WHEN reminders.status='sent' AND (EXCLUDED.status='cancelled' OR reminders.remind_at=EXCLUDED.remind_at)
             THEN 'sent' ELSE EXCLUDED.status END,
 is_read=CASE WHEN reminders.status='sent' AND (EXCLUDED.status='cancelled' OR reminders.remind_at=EXCLUDED.remind_at)
             THEN reminders.is_read ELSE FALSE END,
 sent_at=CASE WHEN reminders.status='sent' AND (EXCLUDED.status='cancelled' OR reminders.remind_at=EXCLUDED.remind_at)
             THEN reminders.sent_at ELSE NULL END
 WHERE reminders.version < EXCLUDED.version`, e.ID, e.UserID, e.Title, remindAt, state, e.Version)
	if err != nil {
		return err
	}
	log.Printf("deadline event processed: %s version %d", e.ID, e.Version)
	return nil
}
