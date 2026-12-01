package broker

import (
	"context"
	"strings"

	"minigrid/pkg/model"
)

const (
	EventsExchange = "minigrid.events"

	QueuePortable = "minigrid.tasks.portable"
	QueueJVM      = "minigrid.tasks.jvm"
	QueueLegacy   = "minigrid.tasks.legacy"
)

// QueueForTask returns the persistent queue name for a given task type and optional target hint.
func QueueForTask(taskType model.TaskType, targetHint string) string {
	if h := strings.TrimSpace(strings.ToLower(targetHint)); h != "" {
		return "minigrid.tasks.hint." + h
	}
	switch taskType {
	case model.TaskTypeJVM:
		return QueueJVM
	case model.TaskTypeLegacyCLI:
		return QueueLegacy
	default:
		return QueuePortable
	}
}

// Delivery wraps a consumed task message with explicit acknowledgement controls.
type Delivery struct {
	Message model.TaskMessage
	Ack     func() error
	Nack    func(requeue bool) error
}

// Broker abstracts persistent task queues and Pub/Sub event broadcasting.
type Broker interface {
	// PublishTask enqueues a task persistently onto the target durable queue.
	PublishTask(ctx context.Context, msg model.TaskMessage) error

	// ConsumeTasks starts consuming messages from the specified durable queues.
	ConsumeTasks(ctx context.Context, queues []string) (<-chan Delivery, error)

	// PublishEvent broadcasts a task lifecycle event to the Pub/Sub topic exchange.
	PublishEvent(ctx context.Context, ev model.TaskEvent) error

	// SubscribeEvents subscribes to the Pub/Sub topic exchange.
	// If taskIDFilter is empty, all task status events are received.
	SubscribeEvents(ctx context.Context, taskIDFilter string) (<-chan model.TaskEvent, error)

	// PublishControl broadcasts control signals (e.g. migration/overload commands) to workers.
	PublishControl(ctx context.Context, workerID string, reason string) error

	// SubscribeControl subscribes a worker to control commands addressed to it.
	SubscribeControl(ctx context.Context, workerID string) (<-chan string, error)

	Close() error
}
