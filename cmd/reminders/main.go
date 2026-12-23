package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	deadlinepb "deadline-service/internal/pb/deadlines"
	pb "deadline-service/internal/pb/reminders"
	"deadline-service/internal/platform"
	"deadline-service/internal/reminders"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	app, err := platform.Open(ctx, reminders.Schema)
	if err != nil {
		log.Fatal(err)
	}
	defer app.Close()
	token := os.Getenv("INTERNAL_TOKEN")
	if len(token) < 32 {
		log.Fatal("INTERNAL_TOKEN must be at least 32 characters")
	}
	conn, err := grpc.NewClient(platform.Env("DEADLINES_GRPC_ADDR", "deadlines:9090"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	svc := &reminders.Service{App: app, Deadlines: deadlinepb.NewDeadlinesServiceClient(conn), InternalToken: token}
	go svc.Consume(ctx, platform.Env("KAFKA_BROKER", "kafka:9092"))
	go svc.Schedule(ctx)
	if err := platform.Run(ctx, app, func(server *grpc.Server) { pb.RegisterRemindersServiceServer(server, svc) }, pb.RegisterRemindersServiceHandlerFromEndpoint); err != nil {
		log.Fatal(err)
	}
}
