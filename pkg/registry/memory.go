package registry

import (
	"context"
	"sync"
	"time"

	"minigrid/pkg/model"
)

// MemoryRegistry is an in-memory implementation of Registry for unit and integration tests.
type MemoryRegistry struct {
	mu          sync.Mutex
	workers     map[string]memWorker
	watchers    map[int]chan WorkerWatchEvent
	nextWatchID int
	tasks       map[string]model.Task
	checkpoints map[string]model.Checkpoint
	claims      map[string]string

	leaderMu     sync.Mutex
	leader       *LeaderInfo
	leaderChange chan struct{}
}

type memWorker struct {
	info      model.WorkerInfo
	expiresAt time.Time
}

// NewMemoryRegistry creates a new in-memory registry.
func NewMemoryRegistry() *MemoryRegistry {
	return &MemoryRegistry{
		workers:      make(map[string]memWorker),
		watchers:     make(map[int]chan WorkerWatchEvent),
		tasks:        make(map[string]model.Task),
		checkpoints:  make(map[string]model.Checkpoint),
		claims:       make(map[string]string),
		leaderChange: make(chan struct{}),
	}
}

func (m *MemoryRegistry) notifyWatchersLocked(ev WorkerWatchEvent) {
	for _, ch := range m.watchers {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (m *MemoryRegistry) RegisterWorker(ctx context.Context, info model.WorkerInfo, ttlSeconds int64) error {
	if ttlSeconds <= 0 {
		ttlSeconds = 6
	}
	ttl := time.Duration(ttlSeconds) * time.Second

	m.mu.Lock()
	m.workers[info.ID] = memWorker{info: info, expiresAt: time.Now().Add(ttl)}
	m.notifyWatchersLocked(WorkerWatchEvent{Type: WorkerPut, Worker: info, ID: info.ID})
	m.mu.Unlock()

	go func() {
		ticker := time.NewTicker(ttl / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.mu.Lock()
				w, ok := m.workers[info.ID]
				if ok {
					w.expiresAt = time.Now().Add(ttl)
					m.workers[info.ID] = w
				}
				m.mu.Unlock()
			}
		}
	}()

	return nil
}

func (m *MemoryRegistry) UpdateWorker(_ context.Context, info model.WorkerInfo) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.workers[info.ID]
	if !ok {
		w = memWorker{expiresAt: time.Now().Add(6 * time.Second)}
	}
	w.info = info
	m.workers[info.ID] = w
	m.notifyWatchersLocked(WorkerWatchEvent{Type: WorkerPut, Worker: info, ID: info.ID})
	return nil
}

func (m *MemoryRegistry) DeregisterWorker(_ context.Context, workerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.workers[workerID]; ok {
		delete(m.workers, workerID)
		m.notifyWatchersLocked(WorkerWatchEvent{Type: WorkerDelete, ID: workerID})
	}
	for taskID, owner := range m.claims {
		if owner == workerID {
			delete(m.claims, taskID)
		}
	}
	return nil
}

// ExpireWorker simulates an abrupt worker crash (lease expiry) for tests.
func (m *MemoryRegistry) ExpireWorker(workerID string) {
	_ = m.DeregisterWorker(context.Background(), workerID)
}

func (m *MemoryRegistry) ListWorkers(_ context.Context) ([]model.WorkerInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	out := make([]model.WorkerInfo, 0, len(m.workers))
	for id, w := range m.workers {
		if now.After(w.expiresAt) {
			delete(m.workers, id)
			m.notifyWatchersLocked(WorkerWatchEvent{Type: WorkerDelete, ID: id})
			continue
		}
		out = append(out, w.info)
	}
	return out, nil
}

func (m *MemoryRegistry) WatchWorkers(ctx context.Context) (<-chan WorkerWatchEvent, error) {
	ch := make(chan WorkerWatchEvent, 32)
	m.mu.Lock()
	id := m.nextWatchID
	m.nextWatchID++
	m.watchers[id] = ch
	m.mu.Unlock()

	go func() {
		<-ctx.Done()
		m.mu.Lock()
		delete(m.watchers, id)
		m.mu.Unlock()
		close(ch)
	}()
	return ch, nil
}

func (m *MemoryRegistry) CampaignLeader(ctx context.Context, leader LeaderInfo, _ int, onElected func(leaderCtx context.Context)) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		m.leaderMu.Lock()
		if m.leader == nil {
			copied := leader
			m.leader = &copied
			close(m.leaderChange)
			m.leaderChange = make(chan struct{})
			m.leaderMu.Unlock()

			onElected(ctx)

			m.leaderMu.Lock()
			if m.leader != nil && m.leader.CoordinatorID == leader.CoordinatorID {
				m.leader = nil
				close(m.leaderChange)
				m.leaderChange = make(chan struct{})
			}
			m.leaderMu.Unlock()
			return ctx.Err()
		}
		ch := m.leaderChange
		m.leaderMu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (m *MemoryRegistry) CurrentLeader(_ context.Context) (LeaderInfo, error) {
	m.leaderMu.Lock()
	defer m.leaderMu.Unlock()
	if m.leader == nil {
		return LeaderInfo{}, ErrNotFound
	}
	return *m.leader, nil
}

func (m *MemoryRegistry) SaveTask(_ context.Context, task model.Task) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tasks[task.ID] = task
	return nil
}

func (m *MemoryRegistry) GetTask(_ context.Context, taskID string) (model.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[taskID]
	if !ok {
		return model.Task{}, ErrNotFound
	}
	return t, nil
}

func (m *MemoryRegistry) ListTasks(_ context.Context) ([]model.Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.Task, 0, len(m.tasks))
	for _, t := range m.tasks {
		out = append(out, t)
	}
	return out, nil
}

func (m *MemoryRegistry) ClaimTask(_ context.Context, taskID string, workerID string, _ int32) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.claims[taskID]; exists {
		return false, nil
	}
	m.claims[taskID] = workerID
	return true, nil
}

func (m *MemoryRegistry) ReleaseClaim(_ context.Context, taskID string, workerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if owner, exists := m.claims[taskID]; exists && owner == workerID {
		delete(m.claims, taskID)
	}
	return nil
}

func (m *MemoryRegistry) SaveCheckpoint(_ context.Context, taskID string, cp model.Checkpoint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.checkpoints[taskID] = cp
	return nil
}

func (m *MemoryRegistry) GetCheckpoint(_ context.Context, taskID string) (*model.Checkpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp, ok := m.checkpoints[taskID]
	if !ok {
		return nil, nil
	}
	copied := cp
	return &copied, nil
}

func (m *MemoryRegistry) Close() error {
	return nil
}
