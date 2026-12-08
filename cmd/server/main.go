// Сервер мікросервісу обробки медіафайлів (gRPC).
package main

import (
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"media-service/internal/service"
	pb "media-service/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	addr := getenv("MEDIA_ADDR", ":50051")
	apiKey := getenv("MEDIA_API_KEY", "secret-media-token")
	stageDelay := 600 * time.Millisecond
	if v := os.Getenv("STAGE_DELAY"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			log.Fatalf("[SERVER] STAGE_DELAY=%q: очікується тривалість, наприклад 500ms", v)
		}
		stageDelay = d
	}

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("[SERVER] Failed to listen on %s: %v", addr, err)
	}

	auth := service.Auth{APIKey: apiKey}
	srv := grpc.NewServer(
		grpc.UnaryInterceptor(auth.UnaryInterceptor),
		grpc.StreamInterceptor(auth.StreamInterceptor),
	)
	pb.RegisterMediaServiceServer(srv, service.NewMediaServer(stageDelay))
	reflection.Register(srv) // опис сервісу для grpcurl і Postman

	go func() {
		quit := make(chan os.Signal, 1)
		signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
		<-quit
		log.Println("[SERVER] Shutting down gracefully...")
		srv.GracefulStop()
	}()

	log.Printf("[SERVER] Starting Media Processing gRPC service on %s...", addr)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("[SERVER] Serve error: %v", err)
	}
	log.Println("[SERVER] Stopped")
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
