package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"minigrid/pkg/model"
)

const ControlExchange = "minigrid.control"

// RabbitMQBroker implements Broker over AMQP 0-9-1 with persistent queues and topic Pub/Sub.
type RabbitMQBroker struct {
	url  string
	conn *amqp.Connection
	mu   sync.Mutex
}

// NewRabbitMQBroker connects to RabbitMQ (with retry) and declares core exchanges and durable queues.
func NewRabbitMQBroker(ctx context.Context, amqpURL string) (*RabbitMQBroker, error) {
	var conn *amqp.Connection
	var err error
	for attempt := 1; attempt <= 20; attempt++ {
		conn, err = amqp.Dial(amqpURL)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	if err != nil {
		return nil, fmt.Errorf("connect rabbitmq (%s): %w", amqpURL, err)
	}

	b := &RabbitMQBroker{url: amqpURL, conn: conn}
	if err := b.declareTopology(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return b, nil
}

func (b *RabbitMQBroker) declareTopology() error {
	ch, err := b.conn.Channel()
	if err != nil {
		return fmt.Errorf("open channel: %w", err)
	}
	defer ch.Close()

	if err := ch.ExchangeDeclare(EventsExchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare events exchange: %w", err)
	}
	if err := ch.ExchangeDeclare(ControlExchange, "topic", false, false, false, false, nil); err != nil {
		return fmt.Errorf("declare control exchange: %w", err)
	}

	for _, q := range []string{QueuePortable, QueueJVM, QueueLegacy} {
		if _, err := ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare queue %s: %w", q, err)
		}
	}
	return nil
}

func (b *RabbitMQBroker) PublishTask(ctx context.Context, msg model.TaskMessage) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	ch, err := b.conn.Channel()
	if err != nil {
		return fmt.Errorf("open publish channel: %w", err)
	}
	defer ch.Close()

	queueName := QueueForTask(msg.Type, msg.TargetHint)
	if _, err := ch.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		return fmt.Errorf("ensure queue %s: %w", queueName, err)
	}

	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal task message: %w", err)
	}

	return ch.PublishWithContext(ctx, "", queueName, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent, // Survives broker restart and offline workers.
		Timestamp:    time.Now().UTC(),
		MessageId:    msg.TaskID,
		Body:         body,
	})
}

func (b *RabbitMQBroker) ConsumeTasks(ctx context.Context, queues []string) (<-chan Delivery, error) {
	ch, err := b.conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open consume channel: %w", err)
	}

	// Prefetch 1 ensures fair load distribution and prevents unstarted tasks from stalling on crash.
	if err := ch.Qos(1, 0, false); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("set qos: %w", err)
	}

	out := make(chan Delivery, 16)
	var wg sync.WaitGroup

	for _, q := range queues {
		if _, err := ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
			_ = ch.Close()
			return nil, fmt.Errorf("declare queue %s: %w", q, err)
		}
		msgs, err := ch.Consume(q, "", false, false, false, false, nil)
		if err != nil {
			_ = ch.Close()
			return nil, fmt.Errorf("consume queue %s: %w", q, err)
		}

		wg.Add(1)
		go func(deliveries <-chan amqp.Delivery) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case d, ok := <-deliveries:
					if !ok {
						return
					}
					var msg model.TaskMessage
					if err := json.Unmarshal(d.Body, &msg); err != nil {
						_ = d.Nack(false, false)
						continue
					}
					del := d
					wrapped := Delivery{
						Message: msg,
						Ack:     func() error { return del.Ack(false) },
						Nack:    func(requeue bool) error { return del.Nack(false, requeue) },
					}
					select {
					case out <- wrapped:
					case <-ctx.Done():
						return
					}
				}
			}
		}(msgs)
	}

	go func() {
		<-ctx.Done()
		_ = ch.Close()
		wg.Wait()
		close(out)
	}()

	return out, nil
}

func (b *RabbitMQBroker) PublishEvent(ctx context.Context, ev model.TaskEvent) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	ch, err := b.conn.Channel()
	if err != nil {
		return fmt.Errorf("open event channel: %w", err)
	}
	defer ch.Close()

	body, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	routingKey := "task.status." + ev.TaskID
	return ch.PublishWithContext(ctx, EventsExchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		Body:         body,
	})
}

func (b *RabbitMQBroker) SubscribeEvents(ctx context.Context, taskIDFilter string) (<-chan model.TaskEvent, error) {
	ch, err := b.conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open subscribe channel: %w", err)
	}

	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("declare subscriber queue: %w", err)
	}

	bindingKey := "task.status.#"
	if taskIDFilter != "" {
		bindingKey = "task.status." + taskIDFilter
	}
	if err := ch.QueueBind(q.Name, bindingKey, EventsExchange, false, nil); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("bind subscriber queue: %w", err)
	}

	msgs, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("consume events: %w", err)
	}

	out := make(chan model.TaskEvent, 64)
	go func() {
		defer close(out)
		defer ch.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-msgs:
				if !ok {
					return
				}
				var ev model.TaskEvent
				if err := json.Unmarshal(d.Body, &ev); err != nil {
					continue
				}
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out, nil
}

func (b *RabbitMQBroker) PublishControl(ctx context.Context, workerID string, reason string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	ch, err := b.conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	return ch.PublishWithContext(ctx, ControlExchange, "control.migrate."+workerID, false, false, amqp.Publishing{
		ContentType: "text/plain",
		Body:        []byte(reason),
	})
}

func (b *RabbitMQBroker) SubscribeControl(ctx context.Context, workerID string) (<-chan string, error) {
	ch, err := b.conn.Channel()
	if err != nil {
		return nil, err
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		_ = ch.Close()
		return nil, err
	}
	if err := ch.QueueBind(q.Name, "control.migrate."+workerID, ControlExchange, false, nil); err != nil {
		_ = ch.Close()
		return nil, err
	}
	msgs, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		_ = ch.Close()
		return nil, err
	}

	out := make(chan string, 8)
	go func() {
		defer close(out)
		defer ch.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-msgs:
				if !ok {
					return
				}
				select {
				case out <- string(d.Body):
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}

func (b *RabbitMQBroker) Close() error {
	if b.conn != nil {
		return b.conn.Close()
	}
	return nil
}
