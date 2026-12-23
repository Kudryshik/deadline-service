package reminders

import (
	"context"
	"log"
	"time"

	pb "deadline-service/internal/pb/deadlines"
	"google.golang.org/grpc/metadata"
)

type dueReminder struct {
	id, user string
	version  int64
}

// Планировщик проверяет время, даже если новых сообщений Kafka нет.
func (s *Service) Schedule(ctx context.Context) {
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if err := s.sendDue(ctx); err != nil {
			log.Printf("scheduler: %v", err)
		}
	}
}

func (s *Service) sendDue(ctx context.Context) error {
	rows, err := s.App.DB.Query(ctx, "SELECT deadline_id,user_id,version FROM reminders WHERE status='pending' AND remind_at<=now() ORDER BY remind_at")
	if err != nil {
		return err
	}
	var due []dueReminder
	for rows.Next() {
		var r dueReminder
		if err := rows.Scan(&r.id, &r.user, &r.version); err != nil {
			rows.Close()
			return err
		}
		due = append(due, r)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for _, r := range due {
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		call = metadata.AppendToOutgoingContext(call, "x-internal-token", s.InternalToken)
		result, err := s.Deadlines.CheckReminder(call, &pb.CheckReminderRequest{Id: r.id, UserId: r.user, Version: r.version})
		cancel()
		if err != nil {
			// Если Deadlines недоступен, оставляем напоминание ожидающим для повторной проверки.
			return err
		}
		log.Printf("gRPC Deadlines.CheckReminder: deadline=%s decision=%s", r.id, result.Decision)
		state := ""
		switch result.Decision {
		case pb.ReminderDecision_REMINDER_DECISION_SEND:
			state = "sent"
		case pb.ReminderDecision_REMINDER_DECISION_CANCEL:
			state = "cancelled"
		default:
			continue // более новая версия задачи ещё не обработана через Kafka
		}
		// Версия защищает от изменения записи, пока шёл gRPC-запрос.
		if _, err = s.App.DB.Exec(ctx, `UPDATE reminders SET status=$1,sent_at=CASE WHEN $1='sent' THEN now() ELSE NULL END
    WHERE deadline_id=$2 AND version=$3 AND status='pending'`, state, r.id, r.version); err != nil {
			return err
		}
	}
	return nil
}
