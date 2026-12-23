package deadlines

import (
	"context"
	"crypto/subtle"
	"errors"
	"log"
	"time"

	pb "deadline-service/internal/pb/deadlines"
	userspb "deadline-service/internal/pb/users"
	"deadline-service/internal/platform"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Перед созданием задачи проверяем существование владельца в Users по gRPC.
func (s *Service) checkUser(ctx context.Context, id string) error {
	call, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	call = metadata.AppendToOutgoingContext(call, "authorization", platform.Authorization(ctx))
	user, err := s.Users.GetMe(call, &userspb.GetMeRequest{})
	if err != nil {
		if status.Code(err) == codes.NotFound || status.Code(err) == codes.Unauthenticated {
			return status.Error(codes.Unauthenticated, "user not found or token invalid")
		}
		log.Printf("gRPC Users.GetMe: %v", err)
		return status.Error(codes.Unavailable, "users service unavailable")
	}
	if user.Id != id {
		return status.Error(codes.Unauthenticated, "invalid user")
	}
	log.Printf("gRPC Users.GetMe: user verified")
	return nil
}

func reminderDecision(completed bool, current, expected int64, remindAt, now time.Time) pb.ReminderDecision {
	if completed {
		return pb.ReminderDecision_REMINDER_DECISION_CANCEL
	}
	if current != expected || remindAt.After(now) {
		return pb.ReminderDecision_REMINDER_DECISION_WAIT
	}
	return pb.ReminderDecision_REMINDER_DECISION_SEND
}

// Только Reminders может проверять состояние задачи перед отправкой.
// Читаем PostgreSQL напрямую, чтобы не использовать устаревшие данные из Redis.
func (s *Service) CheckReminder(ctx context.Context, r *pb.CheckReminderRequest) (*pb.CheckReminderResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	keys := md.Get("x-internal-token")
	if len(s.InternalToken) < 32 || len(keys) != 1 || subtle.ConstantTimeCompare([]byte(keys[0]), []byte(s.InternalToken)) != 1 {
		return nil, status.Error(codes.PermissionDenied, "internal service token required")
	}
	if r.Id == "" || r.UserId == "" || r.Version < 1 {
		return nil, status.Error(codes.InvalidArgument, "id, user_id and version required")
	}
	var completed bool
	var version int64
	var dueAt time.Time
	var minutes int32
	err := s.App.DB.QueryRow(ctx, "SELECT completed,version,due_at,remind_before_minutes FROM deadlines WHERE id=$1 AND user_id=$2", r.Id, r.UserId).Scan(&completed, &version, &dueAt, &minutes)
	if errors.Is(err, pgx.ErrNoRows) {
		return &pb.CheckReminderResponse{Decision: pb.ReminderDecision_REMINDER_DECISION_CANCEL}, nil
	}
	if err != nil {
		return nil, platform.DBError(err)
	}
	decision := reminderDecision(completed, version, r.Version, dueAt.Add(-time.Duration(minutes)*time.Minute), time.Now())
	return &pb.CheckReminderResponse{Decision: decision}, nil
}
