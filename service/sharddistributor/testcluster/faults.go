package testcluster

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"go.uber.org/yarpc"

	"github.com/cadence-workflow/shard-manager/client/sharddistributorexecutor"
	"github.com/cadence-workflow/shard-manager/common/types"
)

// FaultPolicy is the chance, from 0 to 1, that an executor's heartbeat call suffers each fault.
// The chances add up, so their sum should be at most 1. The zero policy injects no faults.
type FaultPolicy struct {
	// DropRequest is the chance that a call fails before it reaches the server.
	DropRequest float64
	// DropResponse is the chance that the server handles a call, but the executor gets an error.
	DropResponse float64
	// Delay is the chance that a call reaches the server late, by up to MaxDelay.
	// If the executor stops waiting first, the call still reaches the server, and the executor gets an error.
	Delay    float64
	MaxDelay time.Duration
}

var (
	errDroppedRequest  = errors.New("injected fault: request dropped")
	errDroppedResponse = errors.New("injected fault: response dropped")
)

type fault int

const (
	noFault fault = iota
	dropRequest
	dropResponse
	delayCall
)

// faultyClient applies an executor's fault policy to its heartbeat calls.
type faultyClient struct {
	client sharddistributorexecutor.Client

	mu     sync.Mutex
	random *rand.Rand
	policy FaultPolicy
	// closed is set once the client waits for its late calls. Calls delayed after that are dropped,
	// so no late call is added while the wait is in progress.
	closed bool

	// lateCalls tracks calls that reach the server after the executor stopped waiting for them.
	lateCalls sync.WaitGroup
}

var _ sharddistributorexecutor.Client = (*faultyClient)(nil)

func newFaultyClient(client sharddistributorexecutor.Client, random *rand.Rand) *faultyClient {
	return &faultyClient{client: client, random: random}
}

func (c *faultyClient) setPolicy(policy FaultPolicy) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.policy = policy
}

// next draws the fault of the next call. It draws the same random numbers for every call,
// so a seed gives the same faults call by call whatever the policy.
func (c *faultyClient) next() (fault, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	draw, delayShare := c.random.Float64(), c.random.Float64()
	policy := c.policy
	switch {
	case draw < policy.DropRequest:
		return dropRequest, 0
	case draw < policy.DropRequest+policy.DropResponse:
		return dropResponse, 0
	case draw < policy.DropRequest+policy.DropResponse+policy.Delay:
		return delayCall, time.Duration(delayShare * float64(policy.MaxDelay))
	default:
		return noFault, 0
	}
}

func (c *faultyClient) Heartbeat(
	ctx context.Context,
	request *types.ExecutorHeartbeatRequest,
	opts ...yarpc.CallOption,
) (*types.ExecutorHeartbeatResponse, error) {
	fault, delay := c.next()
	switch fault {
	case dropRequest:
		return nil, errDroppedRequest
	case dropResponse:
		if _, err := c.client.Heartbeat(ctx, request, opts...); err != nil {
			return nil, err
		}
		return nil, errDroppedResponse
	case delayCall:
		return c.delayedHeartbeat(ctx, delay, request, opts...)
	default:
		return c.client.Heartbeat(ctx, request, opts...)
	}
}

func (c *faultyClient) delayedHeartbeat(
	ctx context.Context,
	delay time.Duration,
	request *types.ExecutorHeartbeatRequest,
	opts ...yarpc.CallOption,
) (*types.ExecutorHeartbeatResponse, error) {
	arrival := time.Now().Add(delay)
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		return c.client.Heartbeat(ctx, request, opts...)
	case <-ctx.Done():
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.closed {
			return nil, ctx.Err()
		}
		// The call is already on its way, so it still reaches the server, with a deadline of its own.
		c.lateCalls.Go(func() {
			time.Sleep(time.Until(arrival))
			lateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), waitTimeout)
			defer cancel()
			_, _ = c.client.Heartbeat(lateCtx, request, opts...)
		})
		return nil, ctx.Err()
	}
}

// waitForLateCalls waits until every late call has reached the server or failed, and drops later ones.
func (c *faultyClient) waitForLateCalls() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()

	c.lateCalls.Wait()
}
