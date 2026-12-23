package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

type App struct {
	DB     *pgxpool.Pool
	Redis  *redis.Client
	secret []byte
}

func Env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func Open(ctx context.Context, schema string) (*App, error) {
	secret := os.Getenv("JWT_SECRET")
	if len(secret) < 32 {
		return nil, errors.New("JWT_SECRET must be at least 32 characters")
	}
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return nil, err
	}
	if _, err = db.Exec(ctx, schema); err != nil {
		db.Close()
		return nil, err
	}
	app := &App{DB: db, secret: []byte(secret)}
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		app.Redis = redis.NewClient(&redis.Options{Addr: addr})
	}
	return app, nil
}

func (a *App) Close() {
	a.DB.Close()
	if a.Redis != nil {
		a.Redis.Close()
	}
}

func (a *App) ReadCache(ctx context.Context, key string, result any) bool {
	if a.Redis == nil {
		return false
	}
	value, err := a.Redis.Get(ctx, key).Bytes()
	if err != nil || json.Unmarshal(value, result) != nil {
		return false
	}
	log.Printf("cache hit: %s", key)
	return true
}

func (a *App) WriteCache(ctx context.Context, key string, value any) {
	if a.Redis == nil {
		return
	}
	data, err := json.Marshal(value)
	if err != nil {
		return
	}
	if err = a.Redis.Set(ctx, key, data, time.Minute).Err(); err != nil {
		log.Printf("cache set: %v", err)
	}
}

func (a *App) Invalidate(ctx context.Context, key string) {
	if a.Redis == nil {
		return
	}
	if err := a.Redis.Del(ctx, key).Err(); err != nil {
		log.Printf("cache delete: %v", err)
	}
}

func (a *App) Token(id string) (string, error) {
	claims := jwt.RegisteredClaims{
		Subject: id, Issuer: "deadline-service",
		IssuedAt:  jwt.NewNumericDate(time.Now()),
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(24 * time.Hour)),
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(a.secret)
}

func Authorization(ctx context.Context) string {
	md, _ := metadata.FromIncomingContext(ctx)
	auth := md.Get("authorization")
	if len(auth) == 0 {
		auth = md.Get("grpcgateway-authorization")
	}
	if len(auth) == 0 {
		return ""
	}
	return auth[0]
}

func (a *App) UserID(ctx context.Context) (string, error) {
	auth := Authorization(ctx)
	if !strings.HasPrefix(auth, "Bearer ") {
		return "", status.Error(codes.Unauthenticated, "Bearer token required")
	}
	claims := &jwt.RegisteredClaims{}
	token, err := jwt.ParseWithClaims(strings.TrimPrefix(auth, "Bearer "), claims,
		func(*jwt.Token) (any, error) { return a.secret, nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer("deadline-service"), jwt.WithExpirationRequired())
	if err != nil || !token.Valid || claims.Subject == "" {
		return "", status.Error(codes.Unauthenticated, "invalid or expired token")
	}
	return claims.Subject, nil
}

func DBError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return status.Error(codes.NotFound, "not found")
	}
	log.Printf("database: %v", err)
	return status.Error(codes.Internal, "database error")
}

// Запускает gRPC и HTTP gateway в одном процессе.
func Run(ctx context.Context, app *App, register func(*grpc.Server),
	gateway func(context.Context, *runtime.ServeMux, string, []grpc.DialOption) error) error {
	grpcAddr := Env("GRPC_ADDR", ":9090")
	listener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return err
	}
	server := grpc.NewServer()
	register(server)
	reflection.Register(server)
	defer server.Stop()

	mux := runtime.NewServeMux(runtime.WithMarshalerOption(runtime.MIMEWildcard,
		&runtime.JSONPb{MarshalOptions: protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}}))
	if err := gateway(ctx, mux, "127.0.0.1"+grpcAddr, []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}); err != nil {
		return err
	}
	routes := http.NewServeMux()
	routes.Handle("/", mux)
	routes.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		check, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if app.DB.Ping(check) != nil || (app.Redis != nil && app.Redis.Ping(check).Err() != nil) {
			http.Error(w, "dependencies unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok"))
	})
	httpServer := &http.Server{Addr: Env("HTTP_ADDR", ":8080"), ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			routes.ServeHTTP(w, r)
		})}
	errCh := make(chan error, 2)
	go func() { errCh <- server.Serve(listener) }()
	go func() { errCh <- httpServer.ListenAndServe() }()
	log.Printf("HTTP %s, gRPC %s", httpServer.Addr, grpcAddr)
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdown)
	case err := <-errCh:
		return fmt.Errorf("server: %w", err)
	}
}
