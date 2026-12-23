package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"deadline-service/internal/deadlines"
	pb "deadline-service/internal/pb/deadlines"
	userspb "deadline-service/internal/pb/users"
	"deadline-service/internal/platform"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	app, err := platform.Open(ctx, deadlines.Schema)
	if err != nil {
		log.Fatal(err)
	}
	defer app.Close()
	token := os.Getenv("INTERNAL_TOKEN")
	if len(token) < 32 {
		log.Fatal("INTERNAL_TOKEN must be at least 32 characters")
	}
	conn, err := grpc.NewClient(platform.Env("USERS_GRPC_ADDR", "users:9090"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	svc := &deadlines.Service{App: app, Users: userspb.NewUsersServiceClient(conn), InternalToken: token}
	go svc.Publish(ctx, platform.Env("KAFKA_BROKER", "kafka:9092"))
	if err := platform.Run(ctx, app, func(server *grpc.Server) { pb.RegisterDeadlinesServiceServer(server, svc) }, pb.RegisterDeadlinesServiceHandlerFromEndpoint); err != nil {
		log.Fatal(err)
	}
}
