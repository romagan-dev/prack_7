// Консольний gRPC-клієнт мікросервісу обробки медіафайлів.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	pb "media-service/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func main() {
	addr := flag.String("addr", "localhost:50051", "адреса gRPC-сервера")
	apiKey := flag.String("key", "secret-media-token", "сервісний API-ключ (x-api-key)")
	filename := flag.String("file", "input_video.mov", "ім'я вхідного файлу")
	format := flag.String("format", "MP4", "цільовий формат: PNG, JPEG, WEBP, MP4")
	quality := flag.Int("quality", 85, "рівень якості 1–100")
	flag.Parse()

	target, ok := pb.MediaFormat_value["MEDIA_FORMAT_"+strings.ToUpper(*format)]
	if !ok {
		fail("невідомий формат %q", *format)
	}

	fmt.Println("=== Media Processing Service CLI Client ===")

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fail("не вдалося створити клієнт: %v", err)
	}
	defer conn.Close()
	client := pb.NewMediaServiceClient(conn)

	req := &pb.ProcessMediaRequest{
		ClientId:     "cli-client",
		Filename:     *filename,
		TargetFormat: pb.MediaFormat(target),
		QualityLevel: int32(*quality),
	}

	// Крок 1. Негативні сценарії автентифікації
	fmt.Println("\n[Step 1] Attempting RPC call WITHOUT authentication metadata...")
	expectUnauthenticated(client, context.Background(), req)

	fmt.Println("\n[Step 1b] Attempting RPC call with an INVALID API key...")
	badCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-api-key", "wrong-token"))
	expectUnauthenticated(client, badCtx, req)

	// Контекст із коректними метаданими для всіх наступних викликів
	authCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-api-key", *apiKey))

	// Крок 2. Реєстрація завдання
	fmt.Printf("\n[Step 2] Sending SubmitJob request with valid metadata (x-api-key: %s)...\n", *apiKey)
	ctx, cancel := context.WithTimeout(authCtx, 5*time.Second)
	job, err := client.SubmitJob(ctx, req)
	cancel()
	if err != nil {
		reportAndExit(err)
	}
	fmt.Println("[SUCCESS] Job created successfully:")
	fmt.Printf("  - Job ID:        %s\n", job.GetJobId())
	fmt.Printf("  - Initial State: %s\n", job.GetStatus())
	fmt.Printf("  - Submitted At:  %s\n", time.Unix(job.GetCreatedAt(), 0).Format("2006-01-02 15:04:05"))

	// Крок 3. Потокове відстеження прогресу
	fmt.Println("\n[Step 3] Subscribing to Server Streaming: TrackProgress...")
	streamCtx, streamCancel := context.WithTimeout(authCtx, 60*time.Second)
	defer streamCancel()
	stream, err := client.TrackProgress(streamCtx, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		reportAndExit(err)
	}
	for {
		update, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break // сервер коректно завершив потік
		}
		if err != nil {
			reportAndExit(err)
		}
		suffix := "..."
		if update.GetIsCompleted() {
			suffix = "!"
		}
		fmt.Printf("  [%d%%] %s%s\n", update.GetProgressPercent(), update.GetCurrentStage(), suffix)
	}

	// Крок 4. Фінальний стан
	fmt.Println("\n[Step 4] Checking final job status via GetJobStatus RPC...")
	ctx, cancel = context.WithTimeout(authCtx, 5*time.Second)
	st, err := client.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	cancel()
	if err != nil {
		reportAndExit(err)
	}
	fmt.Printf("  - Current Status: %s\n", st.GetStatus())
	fmt.Printf("  - Progress:       %d%%\n", st.GetProgressPercent())
	if st.GetCompletedAt() > 0 {
		fmt.Printf("  - Completed At:   %s\n", time.Unix(st.GetCompletedAt(), 0).Format("2006-01-02 15:04:05"))
	}

	// Крок 5. Обробка codes.NotFound
	fmt.Println("\n[Step 5] Requesting status of a non-existent job...")
	ctx, cancel = context.WithTimeout(authCtx, 5*time.Second)
	_, err = client.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: "00000000-0000-4000-8000-000000000000"})
	cancel()
	if status.Code(err) == codes.NotFound {
		s, _ := status.FromError(err)
		fmt.Printf("[INFO] Server returned %s as expected: %s\n", s.Code(), s.Message())
	} else {
		fmt.Printf("[WARN] Expected NotFound, got: %v\n", err)
	}

	fmt.Println("\n=== Processing pipeline finished successfully ===")
}

// expectUnauthenticated виконує виклик і перевіряє, що сервер відмовив у доступі.
func expectUnauthenticated(client pb.MediaServiceClient, ctx context.Context, req *pb.ProcessMediaRequest) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := client.SubmitJob(ctx, req)
	if err == nil {
		fail("сервер прийняв запит без коректного ключа — автентифікація не працює")
	}
	fmt.Printf("[ERROR] Server responded with gRPC error: %v\n", err)
	if st, ok := status.FromError(err); ok && st.Code() == codes.Unauthenticated {
		fmt.Println("[INFO] Access denied as expected. Authentication enforcement verified successfully.")
		return
	}
	fail("очікувався codes.Unauthenticated, отримано %s", status.Code(err))
}

// reportAndExit виводить зрозуміле повідомлення за gRPC-кодом помилки.
func reportAndExit(err error) {
	st, _ := status.FromError(err)
	switch st.Code() {
	case codes.Unauthenticated:
		fail("доступ заборонено: перевірте API-ключ (%s)", st.Message())
	case codes.Unavailable:
		fail("сервер недоступний: запустіть go run ./cmd/server (%s)", st.Message())
	case codes.InvalidArgument:
		fail("некоректні параметри запиту: %s", st.Message())
	case codes.NotFound:
		fail("завдання не знайдено: %s", st.Message())
	case codes.DeadlineExceeded:
		fail("сервер не відповів вчасно")
	default:
		fail("помилка gRPC %s: %s", st.Code(), st.Message())
	}
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "[FATAL] "+format+"\n", args...)
	os.Exit(1)
}
