package events

import "time"

const Topic = "deadline.events"

// Полное состояние дедлайна позволяет повторно обработать событие без дубликатов.
type Deadline struct {
	ID                  string    `json:"id"`
	UserID              string    `json:"user_id"`
	Title               string    `json:"title"`
	DueAt               time.Time `json:"due_at"`
	RemindBeforeMinutes int32     `json:"remind_before_minutes"`
	Completed           bool      `json:"completed"`
	Deleted             bool      `json:"deleted"`
	Version             int64     `json:"version"`
}
