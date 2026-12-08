// Package service містить реалізацію gRPC-сервісу MediaService.
package service

import (
	"sync"
	"time"

	pb "media-service/proto"
)

// Статуси життєвого циклу завдання.
const (
	StatusQueued      = "QUEUED"
	StatusProcessing  = "PROCESSING"
	StatusInterrupted = "INTERRUPTED" // клієнт розірвав потік; обробку можна продовжити
	StatusCompleted   = "COMPLETED"
)

// Job — завдання обробки медіафайлу.
type Job struct {
	ID           string
	ClientID     string
	Filename     string
	TargetFormat pb.MediaFormat
	Quality      int32
	Status       string
	Progress     int32
	CreatedAt    time.Time
	CompletedAt  time.Time
}

// Store — потокобезпечне сховище завдань у пам'яті.
// Читання (GetJobStatus) виконуються паралельно під RLock, записи — під Lock.
type Store struct {
	mu   sync.RWMutex
	jobs map[string]*Job
}

// NewStore створює порожнє сховище.
func NewStore() *Store {
	return &Store{jobs: make(map[string]*Job)}
}

// Add зберігає нове завдання.
func (s *Store) Add(job Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[job.ID] = &job
}

// Get повертає копію завдання, щоб виклики не могли змінити його поза м'ютексом.
func (s *Store) Get(id string) (Job, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	return *job, true
}

// StartProcessing атомарно переводить завдання в PROCESSING.
// Повертає false, якщо завдання вже обробляється іншим потоком.
func (s *Store) StartProcessing(id string) (Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job := s.jobs[id]
	if job.Status == StatusProcessing {
		return *job, false
	}
	if job.Status != StatusCompleted {
		job.Status = StatusProcessing
	}
	return *job, true
}

// SetProgress оновлює прогрес; на 100% фіксує статус COMPLETED і час завершення.
func (s *Store) SetProgress(id string, percent int32, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job := s.jobs[id]
	job.Progress = percent
	if percent >= 100 {
		job.Status = StatusCompleted
		job.CompletedAt = now
	}
}

// Interrupt позначає обробку перерваною (прогрес зберігається).
func (s *Store) Interrupt(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if job := s.jobs[id]; job.Status == StatusProcessing {
		job.Status = StatusInterrupted
	}
}
