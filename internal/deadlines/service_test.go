package deadlines

import (
	"context"
	"testing"
	"time"

	"deadline-service/internal/events"
	pb "deadline-service/internal/pb/deadlines"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestValidate(t *testing.T) {
	future := time.Now().Add(time.Hour).Format(time.RFC3339)
	past := time.Now().Add(-time.Hour).Format(time.RFC3339)
	for _, tc := range []struct {
		title, due string
		minutes    int32
		valid      bool
	}{
		{"Lab", future, 30, true},
		{"Lab", future, 0, true},
		{"", future, 30, false},
		{"Lab", past, 30, false},
		{"Lab", "tomorrow", 30, false},
		{"Lab", future, -1, false},
		{"Lab", future, 10081, false},
	} {
		_, err := validate(tc.title, "", tc.due, tc.minutes)
		if (err == nil) != tc.valid {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

func TestOverdue(t *testing.T) {
	d := deadline{Deadline: events.Deadline{DueAt: time.Now().Add(-time.Minute)}}
	if !d.response().Overdue {
		t.Fatal("past deadline must be overdue")
	}
	d.Completed = true
	if d.response().Overdue {
		t.Fatal("completed deadline must not be overdue")
	}
}

func TestReminderDecision(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		completed         bool
		current, expected int64
		remindAt          time.Time
		want              pb.ReminderDecision
	}{
		{false, 1, 1, now.Add(-time.Second), pb.ReminderDecision_REMINDER_DECISION_SEND},
		{false, 2, 1, now.Add(-time.Second), pb.ReminderDecision_REMINDER_DECISION_WAIT},
		{false, 1, 1, now.Add(time.Hour), pb.ReminderDecision_REMINDER_DECISION_WAIT},
		{true, 2, 1, now, pb.ReminderDecision_REMINDER_DECISION_CANCEL},
	} {
		if got := reminderDecision(tc.completed, tc.current, tc.expected, tc.remindAt, now); got != tc.want {
			t.Errorf("decision = %v, want %v", got, tc.want)
		}
	}
}

func TestCheckReminderRequiresInternalToken(t *testing.T) {
	s := &Service{InternalToken: "test-internal-token-at-least-32-characters"}
	_, err := s.CheckReminder(context.Background(), &pb.CheckReminderRequest{Id: "task", UserId: "user", Version: 1})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected permission denied, got %v", err)
	}
}
