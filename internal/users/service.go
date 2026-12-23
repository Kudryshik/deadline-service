package users

import (
	"context"
	_ "embed"
	"errors"
	"net/mail"
	"strings"

	pb "deadline-service/internal/pb/users"
	"deadline-service/internal/platform"
	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

//go:embed schema.sql
var Schema string

type Service struct {
	pb.UnimplementedUsersServiceServer
	App *platform.App
}

func (s *Service) Register(ctx context.Context, r *pb.RegisterRequest) (*pb.User, error) {
	name, email := strings.TrimSpace(r.Name), strings.ToLower(strings.TrimSpace(r.Email))
	addr, err := mail.ParseAddress(email)
	if name == "" || len(name) > 100 || err != nil || addr.Address != email || len(email) > 254 || len(r.Password) < 8 || len(r.Password) > 72 {
		return nil, status.Error(codes.InvalidArgument, "name, valid email and password (8-72 bytes) required")
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(r.Password), bcrypt.DefaultCost)
	if err != nil {
		return nil, status.Error(codes.Internal, "password hashing failed")
	}
	user := &pb.User{Name: name, Email: email}
	err = s.App.DB.QueryRow(ctx, "INSERT INTO users(name,email,password_hash) VALUES($1,$2,$3) RETURNING id", name, email, string(hash)).Scan(&user.Id)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, status.Error(codes.AlreadyExists, "email already registered")
		}
		return nil, platform.DBError(err)
	}
	return user, nil
}

func (s *Service) Login(ctx context.Context, r *pb.LoginRequest) (*pb.LoginResponse, error) {
	var id, hash string
	err := s.App.DB.QueryRow(ctx, "SELECT id,password_hash FROM users WHERE email=$1", strings.ToLower(strings.TrimSpace(r.Email))).Scan(&id, &hash)
	if err != nil || bcrypt.CompareHashAndPassword([]byte(hash), []byte(r.Password)) != nil {
		return nil, status.Error(codes.Unauthenticated, "invalid email or password")
	}
	token, err := s.App.Token(id)
	if err != nil {
		return nil, status.Error(codes.Internal, "token creation failed")
	}
	return &pb.LoginResponse{Token: token}, nil
}

func (s *Service) GetMe(ctx context.Context, _ *pb.GetMeRequest) (*pb.User, error) {
	id, err := s.App.UserID(ctx)
	if err != nil {
		return nil, err
	}
	user := &pb.User{}
	err = s.App.DB.QueryRow(ctx, "SELECT id,name,email FROM users WHERE id=$1", id).Scan(&user.Id, &user.Name, &user.Email)
	if err != nil {
		return nil, platform.DBError(err)
	}
	return user, nil
}
