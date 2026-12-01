package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"minigrid/pkg/model"
)

const (
	workersPrefix     = "/minigrid/workers/"
	tasksPrefix       = "/minigrid/tasks/"
	checkpointsPrefix = "/minigrid/checkpoints/"
	claimsPrefix      = "/minigrid/claims/"
	electionPrefix    = "/minigrid/coordinator/election"
)

var ErrNotFound = errors.New("not found")

// EtcdRegistry implements Registry backed by etcd v3 leases, watches, and concurrency.Election.
type EtcdRegistry struct {
	client *clientv3.Client

	mu           sync.Mutex
	workerLeases map[string]clientv3.LeaseID
}

// NewEtcdRegistry connects to an etcd cluster and verifies connectivity.
func NewEtcdRegistry(ctx context.Context, endpoints []string) (*EtcdRegistry, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("create etcd client: %w", err)
	}

	// Wait briefly for etcd readiness on startup.
	var pingErr error
	for attempt := 1; attempt <= 20; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, pingErr = cli.Status(pingCtx, endpoints[0])
		cancel()
		if pingErr == nil {
			break
		}
		select {
		case <-ctx.Done():
			_ = cli.Close()
			return nil, ctx.Err()
		case <-time.After(1500 * time.Millisecond):
		}
	}
	if pingErr != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("etcd not reachable (%v): %w", endpoints, pingErr)
	}

	return &EtcdRegistry{
		client:       cli,
		workerLeases: make(map[string]clientv3.LeaseID),
	}, nil
}

func (r *EtcdRegistry) RegisterWorker(ctx context.Context, info model.WorkerInfo, ttlSeconds int64) error {
	if ttlSeconds <= 0 {
		ttlSeconds = 6
	}
	leaseResp, err := r.client.Grant(ctx, ttlSeconds)
	if err != nil {
		return fmt.Errorf("grant worker lease: %w", err)
	}

	r.mu.Lock()
	r.workerLeases[info.ID] = leaseResp.ID
	r.mu.Unlock()

	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	if _, err := r.client.Put(ctx, workersPrefix+info.ID, string(data), clientv3.WithLease(leaseResp.ID)); err != nil {
		return fmt.Errorf("put worker registration: %w", err)
	}

	kaCh, err := r.client.KeepAlive(ctx, leaseResp.ID)
	if err != nil {
		return fmt.Errorf("start worker lease keepalive: %w", err)
	}

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-kaCh:
				if !ok {
					return
				}
			}
		}
	}()

	return nil
}

func (r *EtcdRegistry) UpdateWorker(ctx context.Context, info model.WorkerInfo) error {
	r.mu.Lock()
	leaseID, ok := r.workerLeases[info.ID]
	r.mu.Unlock()

	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	if ok {
		_, err = r.client.Put(ctx, workersPrefix+info.ID, string(data), clientv3.WithLease(leaseID))
		return err
	}
	_, err = r.client.Put(ctx, workersPrefix+info.ID, string(data))
	return err
}

func (r *EtcdRegistry) DeregisterWorker(ctx context.Context, workerID string) error {
	r.mu.Lock()
	leaseID, ok := r.workerLeases[workerID]
	delete(r.workerLeases, workerID)
	r.mu.Unlock()

	if ok {
		_, err := r.client.Revoke(ctx, leaseID)
		return err
	}
	_, err := r.client.Delete(ctx, workersPrefix+workerID)
	return err
}

func (r *EtcdRegistry) ListWorkers(ctx context.Context) ([]model.WorkerInfo, error) {
	resp, err := r.client.Get(ctx, workersPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	workers := make([]model.WorkerInfo, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var w model.WorkerInfo
		if err := json.Unmarshal(kv.Value, &w); err == nil {
			workers = append(workers, w)
		}
	}
	return workers, nil
}

func (r *EtcdRegistry) WatchWorkers(ctx context.Context) (<-chan WorkerWatchEvent, error) {
	out := make(chan WorkerWatchEvent, 32)
	wch := r.client.Watch(ctx, workersPrefix, clientv3.WithPrefix())

	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case wresp, ok := <-wch:
				if !ok {
					return
				}
				for _, ev := range wresp.Events {
					id := strings.TrimPrefix(string(ev.Kv.Key), workersPrefix)
					switch ev.Type {
					case clientv3.EventTypePut:
						var w model.WorkerInfo
						if err := json.Unmarshal(ev.Kv.Value, &w); err == nil {
							select {
							case out <- WorkerWatchEvent{Type: WorkerPut, Worker: w, ID: id}:
							case <-ctx.Done():
								return
							}
						}
					case clientv3.EventTypeDelete:
						select {
						case out <- WorkerWatchEvent{Type: WorkerDelete, ID: id}:
						case <-ctx.Done():
							return
						}
					}
				}
			}
		}
	}()

	return out, nil
}

func (r *EtcdRegistry) CampaignLeader(ctx context.Context, leader LeaderInfo, ttlSeconds int, onElected func(leaderCtx context.Context)) error {
	if ttlSeconds <= 0 {
		ttlSeconds = 6
	}
	valBytes, err := json.Marshal(leader)
	if err != nil {
		return err
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		session, err := concurrency.NewSession(r.client, concurrency.WithTTL(ttlSeconds))
		if err != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
				continue
			}
		}

		election := concurrency.NewElection(session, electionPrefix)
		if err := election.Campaign(ctx, string(valBytes)); err != nil {
			_ = session.Close()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			time.Sleep(500 * time.Millisecond)
			continue
		}

		leaderCtx, cancelLeader := context.WithCancel(ctx)
		go func() {
			select {
			case <-session.Done():
				cancelLeader()
			case <-leaderCtx.Done():
			}
		}()

		onElected(leaderCtx)
		cancelLeader()

		resignCtx, cancelResign := context.WithTimeout(context.Background(), 2*time.Second)
		_ = election.Resign(resignCtx)
		cancelResign()
		_ = session.Close()
	}
}

func (r *EtcdRegistry) CurrentLeader(ctx context.Context) (LeaderInfo, error) {
	// Query the oldest key under electionPrefix directly (same semantics as concurrency.Election.Leader).
	resp, err := r.client.Get(ctx, electionPrefix+"/", clientv3.WithFirstCreate()...)
	if err != nil {
		return LeaderInfo{}, err
	}
	if len(resp.Kvs) == 0 {
		return LeaderInfo{}, ErrNotFound
	}
	var info LeaderInfo
	if err := json.Unmarshal(resp.Kvs[0].Value, &info); err != nil {
		return LeaderInfo{}, err
	}
	return info, nil
}

func (r *EtcdRegistry) SaveTask(ctx context.Context, task model.Task) error {
	data, err := json.Marshal(task)
	if err != nil {
		return err
	}
	_, err = r.client.Put(ctx, tasksPrefix+task.ID, string(data))
	return err
}

func (r *EtcdRegistry) GetTask(ctx context.Context, taskID string) (model.Task, error) {
	resp, err := r.client.Get(ctx, tasksPrefix+taskID)
	if err != nil {
		return model.Task{}, err
	}
	if len(resp.Kvs) == 0 {
		return model.Task{}, ErrNotFound
	}
	var t model.Task
	if err := json.Unmarshal(resp.Kvs[0].Value, &t); err != nil {
		return model.Task{}, err
	}
	return t, nil
}

func (r *EtcdRegistry) ListTasks(ctx context.Context) ([]model.Task, error) {
	resp, err := r.client.Get(ctx, tasksPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	tasks := make([]model.Task, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var t model.Task
		if err := json.Unmarshal(kv.Value, &t); err == nil {
			tasks = append(tasks, t)
		}
	}
	return tasks, nil
}

func (r *EtcdRegistry) ClaimTask(ctx context.Context, taskID string, workerID string, _ int32) (bool, error) {
	claimKey := claimsPrefix + taskID

	r.mu.Lock()
	leaseID, hasLease := r.workerLeases[workerID]
	r.mu.Unlock()

	var putOp clientv3.Op
	if hasLease {
		putOp = clientv3.OpPut(claimKey, workerID, clientv3.WithLease(leaseID))
	} else {
		putOp = clientv3.OpPut(claimKey, workerID)
	}

	resp, err := r.client.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(claimKey), "=", 0)).
		Then(putOp).
		Commit()
	if err != nil {
		return false, err
	}
	return resp.Succeeded, nil
}

func (r *EtcdRegistry) ReleaseClaim(ctx context.Context, taskID string, workerID string) error {
	claimKey := claimsPrefix + taskID
	_, err := r.client.Txn(ctx).
		If(clientv3.Compare(clientv3.Value(claimKey), "=", workerID)).
		Then(clientv3.OpDelete(claimKey)).
		Commit()
	return err
}

func (r *EtcdRegistry) SaveCheckpoint(ctx context.Context, taskID string, cp model.Checkpoint) error {
	data, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	_, err = r.client.Put(ctx, checkpointsPrefix+taskID, string(data))
	return err
}

func (r *EtcdRegistry) GetCheckpoint(ctx context.Context, taskID string) (*model.Checkpoint, error) {
	resp, err := r.client.Get(ctx, checkpointsPrefix+taskID)
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, nil
	}
	var cp model.Checkpoint
	if err := json.Unmarshal(resp.Kvs[0].Value, &cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

func (r *EtcdRegistry) Close() error {
	if r.client != nil {
		return r.client.Close()
	}
	return nil
}
