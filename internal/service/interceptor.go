package service

import (
	"context"
	"crypto/subtle"
	"log"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// APIKeyHeader — ключ метаданих (HTTP/2-заголовок) з сервісним токеном.
const APIKeyHeader = "x-api-key"

var errUnauthenticated = status.Error(codes.Unauthenticated, "Invalid or missing API key")

// Auth перевіряє сервісний токен у метаданих запиту.
type Auth struct {
	APIKey string
}

func (a Auth) check(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "Metadata is missing")
	}
	keys := md.Get(APIKeyHeader)
	// Порівняння за сталий час — не дає підбирати ключ за часом відповіді
	if len(keys) != 1 || subtle.ConstantTimeCompare([]byte(keys[0]), []byte(a.APIKey)) != 1 {
		return errUnauthenticated
	}
	return nil
}

// Службові методи рефлексії (для grpcurl і Postman) не вимагають ключа:
// вони описують лише контракт, а не дані.
func isPublic(method string) bool {
	return strings.HasPrefix(method, "/grpc.reflection.")
}

// UnaryInterceptor — автентифікація, логування і хронометраж Unary-викликів.
func (a Auth) UnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	authResult := "SUCCESS"
	var resp any
	err := a.check(ctx)
	if err != nil {
		authResult = "REJECTED"
	} else {
		resp, err = handler(ctx, req)
	}
	log.Printf("[INTERCEPTOR] Unary call Method=%s Client=%s Auth=%s Status=%s Duration=%s",
		info.FullMethod, clientAddr(ctx), authResult, status.Code(err), time.Since(start))
	return resp, err
}

// StreamInterceptor захищає потокові методи (TrackProgress) тим самим ключем —
// інакше потік був би «чорним ходом» в обхід Unary-перевірки.
func (a Auth) StreamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if isPublic(info.FullMethod) {
		return handler(srv, ss)
	}
	start := time.Now()
	authResult := "SUCCESS"
	err := a.check(ss.Context())
	if err != nil {
		authResult = "REJECTED"
	} else {
		err = handler(srv, ss)
	}
	log.Printf("[INTERCEPTOR] Stream call Method=%s Client=%s Auth=%s Status=%s Duration=%s",
		info.FullMethod, clientAddr(ss.Context()), authResult, status.Code(err), time.Since(start))
	return err
}

func clientAddr(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return "unknown"
}
