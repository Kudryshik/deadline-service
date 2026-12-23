package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	pb "deadline-service/internal/pb/users"
	"deadline-service/internal/platform"
	"deadline-service/internal/users"
	"google.golang.org/grpc"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	app, err := platform.Open(ctx, users.Schema)
	if err != nil {
		log.Fatal(err)
	}
	defer app.Close()
	svc := &users.Service{App: app}
	if err := platform.Run(ctx, app, func(server *grpc.Server) { pb.RegisterUsersServiceServer(server, svc) }, pb.RegisterUsersServiceHandlerFromEndpoint); err != nil {
		log.Fatal(err)
	}
}
