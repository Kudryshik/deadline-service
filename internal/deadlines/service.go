package deadlines

import (
	"context"
	_ "embed"
	"encoding/json"
	"strings"
	"time"

	"deadline-service/internal/events"
	pb "deadline-service/internal/pb/deadlines"
	userspb "deadline-service/internal/pb/users"
	"deadline-service/internal/platform"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

//go:embed schema.sql
var Schema string

type Service struct {
	pb.UnimplementedDeadlinesServiceServer
	App           *platform.App
	Users         userspb.UsersServiceClient
	InternalToken string
}

type deadline struct {
	events.Deadline
	Description string `json:"description"`
}

const columns = "id,user_id,title,description,due_at,remind_before_minutes,completed,version"

type scanner interface{ Scan(...any) error }

func scan(row scanner) (deadline, error) {
	var d deadline
	err := row.Scan(&d.ID, &d.UserID, &d.Title, &d.Description, &d.DueAt, &d.RemindBeforeMinutes, &d.Completed, &d.Version)
	return d, err
}

func (d deadline) response() *pb.Deadline {
	return &pb.Deadline{Id: d.ID, Title: d.Title, Description: d.Description,
		DueAt: d.DueAt.UTC().Format(time.RFC3339), RemindBeforeMinutes: d.RemindBeforeMinutes,
		Completed: d.Completed, Overdue: !d.Completed && d.DueAt.Before(time.Now())}
}

func validate(title, description, dueAt string, minutes int32) (time.Time, error) {
	due, err := time.Parse(time.RFC3339, dueAt)
	if err != nil || !due.After(time.Now()) {
		return time.Time{}, status.Error(codes.InvalidArgument, "due_at must be a future RFC3339 date")
	}
	if strings.TrimSpace(title) == "" || len(title) > 200 || len(description) > 2000 || minutes < 0 || minutes > 10080 {
		return time.Time{}, status.Error(codes.InvalidArgument, "title required (max 200 bytes), description max 2000, reminder 0-10080 minutes")
	}
	return due, nil
}

func cacheKey(user, id string) string { return "deadline:" + user + ":" + id }

// Изменение дедлайна и запись события выполняются одной транзакцией.
func (s *Service) change(ctx context.Context, user string, deleted bool, query string, args ...any) (*pb.Deadline, error) {
	tx, err := s.App.DB.Begin(ctx)
	if err != nil {
		return nil, platform.DBError(err)
	}
	defer tx.Rollback(ctx)
	d, err := scan(tx.QueryRow(ctx, query, args...))
	if err != nil {
		return nil, platform.DBError(err)
	}
	d.Deleted = deleted
	if deleted {
		d.Version++
	}
	payload, err := json.Marshal(d.Deadline)
	if err != nil {
		return nil, status.Error(codes.Internal, "cannot encode event")
	}
	if _, err = tx.Exec(ctx, "INSERT INTO outbox(deadline_id,payload) VALUES($1,$2)", d.ID, payload); err != nil {
		return nil, platform.DBError(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, platform.DBError(err)
	}
	s.App.Invalidate(ctx, cacheKey(user, d.ID))
	return d.response(), nil
}

func (s *Service) Create(ctx context.Context, r *pb.CreateRequest) (*pb.Deadline, error) {
	user, err := s.App.UserID(ctx)
	if err != nil {
		return nil, err
	}
	due, err := validate(r.Title, r.Description, r.DueAt, r.RemindBeforeMinutes)
	if err != nil {
		return nil, err
	}
	if err := s.checkUser(ctx, user); err != nil {
		return nil, err
	}
	return s.change(ctx, user, false, "INSERT INTO deadlines(user_id,title,description,due_at,remind_before_minutes) VALUES($1,$2,$3,$4,$5) RETURNING "+columns, user, strings.TrimSpace(r.Title), r.Description, due, r.RemindBeforeMinutes)
}

func (s *Service) Get(ctx context.Context, r *pb.GetRequest) (*pb.Deadline, error) {
	user, err := s.App.UserID(ctx)
	if err != nil {
		return nil, err
	}
	key := cacheKey(user, r.Id)
	var d deadline
	if s.App.ReadCache(ctx, key, &d) {
		return d.response(), nil
	}
	d, err = scan(s.App.DB.QueryRow(ctx, "SELECT "+columns+" FROM deadlines WHERE id=$1 AND user_id=$2", r.Id, user))
	if err != nil {
		return nil, platform.DBError(err)
	}
	s.App.WriteCache(ctx, key, d)
	return d.response(), nil
}

func (s *Service) List(ctx context.Context, _ *pb.ListRequest) (*pb.ListResponse, error) {
	user, err := s.App.UserID(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := s.App.DB.Query(ctx, "SELECT "+columns+" FROM deadlines WHERE user_id=$1 ORDER BY due_at", user)
	if err != nil {
		return nil, platform.DBError(err)
	}
	defer rows.Close()
	res := &pb.ListResponse{Deadlines: []*pb.Deadline{}}
	for rows.Next() {
		d, err := scan(rows)
		if err != nil {
			return nil, platform.DBError(err)
		}
		res.Deadlines = append(res.Deadlines, d.response())
	}
	if err = rows.Err(); err != nil {
		return nil, platform.DBError(err)
	}
	return res, nil
}

func (s *Service) Update(ctx context.Context, r *pb.UpdateRequest) (*pb.Deadline, error) {
	user, err := s.App.UserID(ctx)
	if err != nil {
		return nil, err
	}
	due, err := validate(r.Title, r.Description, r.DueAt, r.RemindBeforeMinutes)
	if err != nil {
		return nil, err
	}
	return s.change(ctx, user, false, "UPDATE deadlines SET title=$3,description=$4,due_at=$5,remind_before_minutes=$6,version=version+1 WHERE id=$1 AND user_id=$2 AND NOT completed RETURNING "+columns, r.Id, user, strings.TrimSpace(r.Title), r.Description, due, r.RemindBeforeMinutes)
}

func (s *Service) Complete(ctx context.Context, r *pb.CompleteRequest) (*pb.Deadline, error) {
	user, err := s.App.UserID(ctx)
	if err != nil {
		return nil, err
	}
	return s.change(ctx, user, false, "UPDATE deadlines SET completed=TRUE,version=version+1 WHERE id=$1 AND user_id=$2 RETURNING "+columns, r.Id, user)
}

func (s *Service) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	user, err := s.App.UserID(ctx)
	if err != nil {
		return nil, err
	}
	_, err = s.change(ctx, user, true, "DELETE FROM deadlines WHERE id=$1 AND user_id=$2 RETURNING "+columns, r.Id, user)
	if err != nil {
		return nil, err
	}
	return &pb.DeleteResponse{Deleted: true}, nil
}
