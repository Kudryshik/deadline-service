package reminders

import (
	"context"
	_ "embed"
	"time"

	deadlinepb "deadline-service/internal/pb/deadlines"
	pb "deadline-service/internal/pb/reminders"
	"deadline-service/internal/platform"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

//go:embed schema.sql
var Schema string

type Service struct {
	pb.UnimplementedRemindersServiceServer
	App           *platform.App
	Deadlines     deadlinepb.DeadlinesServiceClient
	InternalToken string
}

type scanner interface{ Scan(...any) error }

const columns = "deadline_id,title,remind_at,status,is_read,sent_at"

func scan(row scanner) (*pb.Reminder, error) {
	r := &pb.Reminder{}
	var remindAt time.Time
	var sentAt *time.Time
	err := row.Scan(&r.DeadlineId, &r.Title, &remindAt, &r.Status, &r.Read, &sentAt)
	if err != nil {
		return nil, err
	}
	r.Id = r.DeadlineId
	r.RemindAt = remindAt.UTC().Format(time.RFC3339)
	if sentAt != nil {
		r.SentAt = sentAt.UTC().Format(time.RFC3339)
	}
	return r, nil
}

func (s *Service) List(ctx context.Context, _ *pb.ListRequest) (*pb.ListResponse, error) {
	user, err := s.App.UserID(ctx)
	if err != nil {
		return nil, err
	}
	res := &pb.ListResponse{Reminders: []*pb.Reminder{}}
	rows, err := s.App.DB.Query(ctx, "SELECT "+columns+" FROM reminders WHERE user_id=$1 ORDER BY remind_at DESC", user)
	if err != nil {
		return nil, platform.DBError(err)
	}
	defer rows.Close()
	for rows.Next() {
		r, err := scan(rows)
		if err != nil {
			return nil, platform.DBError(err)
		}
		res.Reminders = append(res.Reminders, r)
	}
	if err = rows.Err(); err != nil {
		return nil, platform.DBError(err)
	}
	return res, nil
}

func (s *Service) MarkRead(ctx context.Context, r *pb.MarkReadRequest) (*pb.Reminder, error) {
	user, err := s.App.UserID(ctx)
	if err != nil {
		return nil, err
	}
	if r.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "id required")
	}
	notification, err := scan(s.App.DB.QueryRow(ctx, "UPDATE reminders SET is_read=TRUE WHERE deadline_id=$1 AND user_id=$2 AND status='sent' RETURNING "+columns, r.Id, user))
	if err != nil {
		return nil, platform.DBError(err)
	}
	return notification, nil
}
