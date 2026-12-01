package broker

import (
	"context"
	"sync"

	"minigrid/pkg/model"
)

// MemoryBroker is an in-memory implementation of Broker for unit and integration tests.
type MemoryBroker struct {
	mu          sync.Mutex
	queues      map[string][]model.TaskMessage
	queueNotify map[string][]chan struct{}
	subscribers map[int]memSub
	ctrlSubs    map[string][]chan string
	nextSubID   int
	closed      bool
}

type memSub struct {
	filter string
	ch     chan model.TaskEvent
}

// NewMemoryBroker creates a new in-memory broker with persistent-like queues and Pub/Sub.
func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{
		queues:      make(map[string][]model.TaskMessage),
		queueNotify: make(map[string][]chan struct{}),
		subscribers: make(map[int]memSub),
		ctrlSubs:    make(map[string][]chan string),
	}
}

func (m *MemoryBroker) PublishTask(_ context.Context, msg model.TaskMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	q := QueueForTask(msg.Type, msg.TargetHint)
	m.queues[q] = append(m.queues[q], msg)
	for _, ch := range m.queueNotify[q] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return nil
}

func (m *MemoryBroker) ConsumeTasks(ctx context.Context, queues []string) (<-chan Delivery, error) {
	out := make(chan Delivery, 16)
	notify := make(chan struct{}, 16)

	m.mu.Lock()
	for _, q := range queues {
		m.queueNotify[q] = append(m.queueNotify[q], notify)
	}
	m.mu.Unlock()

	popNext := func() (string, model.TaskMessage, bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, q := range queues {
			if len(m.queues[q]) > 0 {
				msg := m.queues[q][0]
				m.queues[q] = m.queues[q][1:]
				return q, msg, true
			}
		}
		return "", model.TaskMessage{}, false
	}

	go func() {
		defer close(out)
		for {
			for {
				q, msg, ok := popNext()
				if !ok {
					break
				}
				capturedQ := q
				capturedMsg := msg
				acked := false
				var ackMu sync.Mutex

				del := Delivery{
					Message: capturedMsg,
					Ack: func() error {
						ackMu.Lock()
						acked = true
						ackMu.Unlock()
						return nil
					},
					Nack: func(requeue bool) error {
						ackMu.Lock()
						defer ackMu.Unlock()
						if acked || !requeue {
							return nil
						}
						m.mu.Lock()
						m.queues[capturedQ] = append([]model.TaskMessage{capturedMsg}, m.queues[capturedQ]...)
						for _, ch := range m.queueNotify[capturedQ] {
							select {
							case ch <- struct{}{}:
							default:
							}
						}
						m.mu.Unlock()
						return nil
					},
				}

				select {
				case out <- del:
				case <-ctx.Done():
					_ = del.Nack(true)
					return
				}
			}

			select {
			case <-ctx.Done():
				return
			case <-notify:
			}
		}
	}()

	return out, nil
}

func (m *MemoryBroker) PublishEvent(_ context.Context, ev model.TaskEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, sub := range m.subscribers {
		if sub.filter == "" || sub.filter == ev.TaskID {
			select {
			case sub.ch <- ev:
			default:
			}
		}
	}
	return nil
}

func (m *MemoryBroker) SubscribeEvents(ctx context.Context, taskIDFilter string) (<-chan model.TaskEvent, error) {
	ch := make(chan model.TaskEvent, 64)
	m.mu.Lock()
	id := m.nextSubID
	m.nextSubID++
	m.subscribers[id] = memSub{filter: taskIDFilter, ch: ch}
	m.mu.Unlock()

	go func() {
		<-ctx.Done()
		m.mu.Lock()
		delete(m.subscribers, id)
		m.mu.Unlock()
		close(ch)
	}()

	return ch, nil
}

func (m *MemoryBroker) PublishControl(_ context.Context, workerID string, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ch := range m.ctrlSubs[workerID] {
		select {
		case ch <- reason:
		default:
		}
	}
	return nil
}

func (m *MemoryBroker) SubscribeControl(ctx context.Context, workerID string) (<-chan string, error) {
	ch := make(chan string, 8)
	m.mu.Lock()
	m.ctrlSubs[workerID] = append(m.ctrlSubs[workerID], ch)
	m.mu.Unlock()

	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch, nil
}

func (m *MemoryBroker) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	return nil
}
