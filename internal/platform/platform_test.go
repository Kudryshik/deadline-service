package platform

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestToken(t *testing.T) {
	app := &App{secret: []byte("test-secret-at-least-32-characters")}
	token, err := app.Token("user-1")
	if err != nil {
		t.Fatal(err)
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
	id, err := app.UserID(ctx)
	if err != nil || id != "user-1" {
		t.Fatalf("id=%q, err=%v", id, err)
	}
	for _, authorization := range []string{"", "Bearer invalid", "Bearer " + token + "x"} {
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", authorization))
		if _, err := app.UserID(ctx); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("accepted invalid token: %v", err)
		}
	}
}
