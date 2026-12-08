package service

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	pb "media-service/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const testKey = "secret-media-token"

// newTestClient запускає справжній gRPC-сервер з інтерцепторами в пам'яті (bufconn).
func newTestClient(t *testing.T, stageDelay time.Duration) (pb.MediaServiceClient, *MediaServer) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	auth := Auth{APIKey: testKey}
	srv := grpc.NewServer(grpc.UnaryInterceptor(auth.UnaryInterceptor), grpc.StreamInterceptor(auth.StreamInterceptor))
	media := NewMediaServer(stageDelay)
	pb.RegisterMediaServiceServer(srv, media)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewMediaServiceClient(conn), media
}

func authed(ctx context.Context) context.Context {
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(APIKeyHeader, testKey))
}

func validReq() *pb.ProcessMediaRequest {
	return &pb.ProcessMediaRequest{ClientId: "test", Filename: "input_video.mov", TargetFormat: pb.MediaFormat_MEDIA_FORMAT_MP4, QualityLevel: 80}
}

func TestAuthInterceptor(t *testing.T) {
	c, _ := newTestClient(t, time.Millisecond)
	ctx := context.Background()

	cases := map[string]context.Context{
		"без метаданих":     ctx,
		"неправильний ключ": metadata.NewOutgoingContext(ctx, metadata.Pairs(APIKeyHeader, "wrong")),
		"два ключі":         metadata.NewOutgoingContext(ctx, metadata.Pairs(APIKeyHeader, "wrong", APIKeyHeader, testKey)),
	}
	for name, cctx := range cases {
		if _, err := c.SubmitJob(cctx, validReq()); status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: очікувався Unauthenticated, отримано %v", name, err)
		}
	}
	if _, err := c.SubmitJob(authed(ctx), validReq()); err != nil {
		t.Fatalf("валідний ключ відхилено: %v", err)
	}

	// Потоковий метод теж захищений
	stream, err := c.TrackProgress(ctx, &pb.GetJobStatusRequest{JobId: "00000000-0000-4000-8000-000000000000"})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("TrackProgress без ключа: очікувався Unauthenticated, отримано %v", err)
	}
}

func TestSubmitValidation(t *testing.T) {
	c, _ := newTestClient(t, time.Millisecond)
	ctx := authed(context.Background())
	bad := []*pb.ProcessMediaRequest{
		{Filename: "a.png", TargetFormat: pb.MediaFormat_MEDIA_FORMAT_PNG, QualityLevel: 50},                        // без client_id
		{ClientId: "x", TargetFormat: pb.MediaFormat_MEDIA_FORMAT_PNG, QualityLevel: 50},                            // без filename
		{ClientId: "x", Filename: "../etc/passwd", TargetFormat: pb.MediaFormat_MEDIA_FORMAT_PNG, QualityLevel: 50}, // шлях
		{ClientId: "x", Filename: "a.png", QualityLevel: 50},                                                        // UNSPECIFIED
		{ClientId: "x", Filename: "a.png", TargetFormat: 42, QualityLevel: 50},                                      // невідомий enum
		{ClientId: "x", Filename: "a.png", TargetFormat: pb.MediaFormat_MEDIA_FORMAT_PNG, QualityLevel: 0},
		{ClientId: "x", Filename: "a.png", TargetFormat: pb.MediaFormat_MEDIA_FORMAT_PNG, QualityLevel: 101},
	}
	for i, req := range bad {
		if _, err := c.SubmitJob(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("випадок %d: очікувався InvalidArgument, отримано %v", i, err)
		}
	}
	resp, err := c.SubmitJob(ctx, validReq())
	if err != nil || resp.GetStatus() != StatusQueued || resp.GetCreatedAt() == 0 || len(resp.GetJobId()) != 36 {
		t.Fatalf("неочікувана відповідь: %v %v", resp, err)
	}
}

func TestGetJobStatusNotFound(t *testing.T) {
	c, _ := newTestClient(t, time.Millisecond)
	ctx := authed(context.Background())
	_, err := c.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: "00000000-0000-4000-8000-000000000000"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("очікувався NotFound, отримано %v", err)
	}
	_, err = c.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: "abc"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("очікувався InvalidArgument, отримано %v", err)
	}
}

func TestTrackProgressFullStream(t *testing.T) {
	c, _ := newTestClient(t, 5*time.Millisecond)
	ctx := authed(context.Background())
	job, _ := c.SubmitJob(ctx, validReq())

	stream, err := c.TrackProgress(ctx, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		t.Fatal(err)
	}
	var got []int32
	for {
		u, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, u.GetProgressPercent())
		if u.GetIsCompleted() != (u.GetProgressPercent() == 100) {
			t.Fatalf("is_completed не відповідає прогресу: %v", u)
		}
	}
	if len(got) != 4 || got[0] != 25 || got[3] != 100 {
		t.Fatalf("очікувались стадії 25,50,75,100; отримано %v", got)
	}
	st, _ := c.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	if st.GetStatus() != StatusCompleted || st.GetProgressPercent() != 100 || st.GetCompletedAt() == 0 {
		t.Fatalf("фінальний стан некоректний: %v", st)
	}
}

func TestTrackProgressCancelAndResume(t *testing.T) {
	c, media := newTestClient(t, 50*time.Millisecond)
	base := authed(context.Background())
	job, _ := c.SubmitJob(base, validReq())

	ctx, cancel := context.WithCancel(base)
	stream, _ := c.TrackProgress(ctx, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	if u, err := stream.Recv(); err != nil || u.GetProgressPercent() != 25 {
		t.Fatalf("перше оновлення: %v %v", u, err)
	}
	cancel() // клієнт розриває з'єднання

	deadline := time.Now().Add(time.Second)
	for {
		j, _ := media.Store.Get(job.GetJobId())
		if j.Status == StatusInterrupted {
			if j.Progress != 25 {
				t.Fatalf("прогрес після обриву %d, очікувалось 25", j.Progress)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("обробку не зупинено після скасування, статус %s", j.Status)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Повторне відстеження продовжує з 50%
	stream, _ = c.TrackProgress(base, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	first, err := stream.Recv()
	if err != nil || first.GetProgressPercent() != 50 {
		t.Fatalf("після відновлення очікувалось 50%%, отримано %v %v", first, err)
	}
}

func TestConcurrentTrackingRejected(t *testing.T) {
	c, _ := newTestClient(t, 100*time.Millisecond)
	ctx := authed(context.Background())
	job, _ := c.SubmitJob(ctx, validReq())
	s1, _ := c.TrackProgress(ctx, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	_ = s1
	time.Sleep(20 * time.Millisecond)
	s2, _ := c.TrackProgress(ctx, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	if _, err := s2.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("другий потік: очікувався FailedPrecondition, отримано %v", err)
	}
}

// Паралельні читання й записи сховища — перевіряється з прапорцем -race.
func TestStoreConcurrentAccess(t *testing.T) {
	c, _ := newTestClient(t, time.Millisecond)
	ctx := authed(context.Background())
	var wg sync.WaitGroup
	ids := make(chan string, 50)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := c.SubmitJob(ctx, validReq())
			if err != nil {
				t.Error(err)
				return
			}
			ids <- r.GetJobId()
			if _, err := c.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: r.GetJobId()}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	close(ids)
	seen := map[string]bool{}
	for id := range ids {
		if seen[id] {
			t.Fatalf("дубль UUID %s", id)
		}
		seen[id] = true
	}
}
