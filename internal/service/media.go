package service

import (
	"context"
	"log"
	"strings"
	"time"
	"unicode/utf8"

	pb "media-service/proto"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Stage — одна технологічна стадія обробки.
type Stage struct {
	Percent int32
	Name    string
}

var videoStages = []Stage{
	{25, "Demuxing input stream"},
	{50, "Encoding video frames"},
	{75, "Remuxing audio and headers"},
	{100, "Process completed successfully"},
}

var imageStages = []Stage{
	{25, "Decoding source image"},
	{50, "Resampling and color conversion"},
	{75, "Compressing to target format"},
	{100, "Process completed successfully"},
}

// StagesFor повертає стадії залежно від цільового формату.
func StagesFor(f pb.MediaFormat) []Stage {
	if f == pb.MediaFormat_MEDIA_FORMAT_MP4 {
		return videoStages
	}
	return imageStages
}

// MediaServer реалізує згенерований інтерфейс pb.MediaServiceServer.
type MediaServer struct {
	pb.UnimplementedMediaServiceServer
	Store      *Store
	StageDelay time.Duration // імітація тривалості однієї стадії
	Now        func() time.Time
}

// NewMediaServer створює сервер з порожнім сховищем.
func NewMediaServer(stageDelay time.Duration) *MediaServer {
	return &MediaServer{Store: NewStore(), StageDelay: stageDelay, Now: time.Now}
}

// SubmitJob реєструє нове завдання зі статусом QUEUED.
func (s *MediaServer) SubmitJob(_ context.Context, req *pb.ProcessMediaRequest) (*pb.JobResponse, error) {
	if err := validateSubmit(req); err != nil {
		return nil, err
	}
	job := Job{
		ID:           uuid.NewString(),
		ClientID:     strings.TrimSpace(req.GetClientId()),
		Filename:     strings.TrimSpace(req.GetFilename()),
		TargetFormat: req.GetTargetFormat(),
		Quality:      req.GetQualityLevel(),
		Status:       StatusQueued,
		CreatedAt:    s.Now(),
	}
	s.Store.Add(job)
	log.Printf("[STORAGE] Job registered: ID=%s Filename=%s TargetFormat=%s Quality=%d Status=%s",
		job.ID, job.Filename, job.TargetFormat, job.Quality, job.Status)

	return &pb.JobResponse{JobId: job.ID, Status: job.Status, CreatedAt: job.CreatedAt.Unix()}, nil
}

// GetJobStatus повертає поточний стан або codes.NotFound.
func (s *MediaServer) GetJobStatus(_ context.Context, req *pb.GetJobStatusRequest) (*pb.JobStatusResponse, error) {
	job, err := s.lookup(req.GetJobId())
	if err != nil {
		return nil, err
	}
	resp := &pb.JobStatusResponse{JobId: job.ID, Status: job.Status, ProgressPercent: job.Progress}
	if !job.CompletedAt.IsZero() {
		resp.CompletedAt = job.CompletedAt.Unix()
	}
	return resp, nil
}

// TrackProgress виконує (імітує) обробку і надсилає клієнту оновлення на кожній стадії.
// Якщо клієнт розірвав з'єднання, обробка негайно зупиняється, а прогрес зберігається:
// повторний виклик продовжить з тієї ж стадії.
func (s *MediaServer) TrackProgress(req *pb.GetJobStatusRequest, stream pb.MediaService_TrackProgressServer) error {
	job, err := s.lookup(req.GetJobId())
	if err != nil {
		return err
	}
	job, ok := s.Store.StartProcessing(job.ID)
	if !ok {
		return status.Errorf(codes.FailedPrecondition, "job %s is already being processed by another stream", job.ID)
	}
	log.Printf("[STREAM] Client connected to track progress for JobID=%s", job.ID)

	if job.Status == StatusCompleted {
		// Завдання вже готове — одразу повідомляємо фінальний стан
		return stream.Send(&pb.ProgressUpdate{JobId: job.ID, CurrentStage: "Process completed successfully", ProgressPercent: 100, IsCompleted: true})
	}

	ctx := stream.Context()
	timer := time.NewTimer(s.StageDelay)
	defer timer.Stop()

	for _, stage := range StagesFor(job.TargetFormat) {
		if stage.Percent <= job.Progress {
			continue // стадію виконано в попередньому потоці
		}
		select {
		case <-ctx.Done():
			s.Store.Interrupt(job.ID)
			log.Printf("[STREAM] Client disconnected, processing stopped for JobID=%s at %d%%", job.ID, s.progressOf(job.ID))
			return status.Error(codes.Canceled, "client canceled tracking")
		case <-timer.C:
		}
		s.Store.SetProgress(job.ID, stage.Percent, s.Now())
		update := &pb.ProgressUpdate{
			JobId:           job.ID,
			CurrentStage:    stage.Name,
			ProgressPercent: stage.Percent,
			IsCompleted:     stage.Percent == 100,
		}
		if err := stream.Send(update); err != nil {
			s.Store.Interrupt(job.ID)
			return err
		}
		log.Printf("[STREAM] JobID=%s -> Sent stage %q (%d%%)", job.ID, stage.Name, stage.Percent)
		timer.Reset(s.StageDelay)
	}
	log.Printf("[STREAM] Progress tracking finished for JobID=%s", job.ID)
	return nil
}

func (s *MediaServer) progressOf(id string) int32 {
	job, _ := s.Store.Get(id)
	return job.Progress
}

func (s *MediaServer) lookup(id string) (Job, error) {
	id = strings.TrimSpace(id)
	if _, err := uuid.Parse(id); err != nil {
		return Job{}, status.Errorf(codes.InvalidArgument, "job_id must be a valid UUID, got %q", id)
	}
	job, ok := s.Store.Get(id)
	if !ok {
		return Job{}, status.Errorf(codes.NotFound, "job %s not found", id)
	}
	return job, nil
}

func validateSubmit(req *pb.ProcessMediaRequest) error {
	switch {
	case strings.TrimSpace(req.GetClientId()) == "":
		return status.Error(codes.InvalidArgument, "client_id is required")
	case strings.TrimSpace(req.GetFilename()) == "":
		return status.Error(codes.InvalidArgument, "filename is required")
	case utf8.RuneCountInString(req.GetFilename()) > 255 || strings.ContainsAny(req.GetFilename(), "/\\\x00"):
		return status.Error(codes.InvalidArgument, "filename must be a plain file name up to 255 characters")
	case req.GetTargetFormat() == pb.MediaFormat_MEDIA_FORMAT_UNSPECIFIED:
		return status.Error(codes.InvalidArgument, "target_format must be specified")
	case pb.MediaFormat_name[int32(req.GetTargetFormat())] == "":
		return status.Errorf(codes.InvalidArgument, "unknown target_format %d", req.GetTargetFormat())
	case req.GetQualityLevel() < 1 || req.GetQualityLevel() > 100:
		return status.Errorf(codes.InvalidArgument, "quality_level must be between 1 and 100, got %d", req.GetQualityLevel())
	}
	return nil
}
