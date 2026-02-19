package test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paul/concurrent-order-processor/domain"
	"github.com/paul/concurrent-order-processor/repository"
	"github.com/paul/concurrent-order-processor/usecase"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newProcessor(numWorkers int) *usecase.Processor {
	repo := repository.NewInMemoryBalanceRepo()
	p := usecase.NewProcessor(numWorkers, repo)
	p.SetSleepRange(1*time.Millisecond, 2*time.Millisecond)
	return p
}

func TestSubmitAndGetBalance(t *testing.T) {
	p := newProcessor(4)

	err := p.Submit(domain.Order{ID: 1, UserID: 10, Amount: 100})
	require.NoError(t, err)

	p.Shutdown()

	assert.Equal(t, 100, p.GetBalance(10))
	assert.Equal(t, 0, p.GetBalance(999))
}

func TestHighConcurrency(t *testing.T) {
	const (
		numWorkers    = 8
		numUsers      = 50
		ordersPerUser = 100
	)

	p := newProcessor(numWorkers)

	var wg sync.WaitGroup
	for u := 1; u <= numUsers; u++ {
		wg.Add(1)
		go func(userID int) {
			defer wg.Done()
			for i := 0; i < ordersPerUser; i++ {
				err := p.Submit(domain.Order{
					ID:     userID*10000 + i,
					UserID: userID,
					Amount: 1,
				})
				require.NoError(t, err)
			}
		}(u)
	}

	wg.Wait()
	p.Shutdown()

	for u := 1; u <= numUsers; u++ {
		assert.Equalf(t, ordersPerUser, p.GetBalance(u),
			"user %d should have balance %d", u, ordersPerUser)
	}
}

func TestSameUserSerialProcessing(t *testing.T) {
	recorder := &overlapRecorder{
		running: make(map[int]bool),
	}
	repo := &recordingRepo{
		inner:    repository.NewInMemoryBalanceRepo(),
		recorder: recorder,
	}

	p := usecase.NewProcessor(4, repo)
	p.SetSleepRange(10*time.Millisecond, 20*time.Millisecond)

	const ordersPerUser = 20
	for i := 0; i < ordersPerUser; i++ {
		require.NoError(t, p.Submit(domain.Order{ID: i, UserID: 1, Amount: 1}))
	}

	p.Shutdown()

	assert.False(t, recorder.overlapDetected.Load(),
		"detected overlapping processing for the same user – serial constraint violated")
	assert.Equal(t, ordersPerUser, p.GetBalance(1))
}

func TestSubmitAfterShutdown(t *testing.T) {
	p := newProcessor(4)
	p.Shutdown()

	err := p.Submit(domain.Order{ID: 1, UserID: 1, Amount: 50})
	require.Error(t, err)
	assert.True(t, errors.Is(err, domain.ErrProcessorShutdown),
		"expected ErrProcessorShutdown, got: %v", err)
}

func TestNoDroppedOrders(t *testing.T) {
	const (
		numWorkers  = 4
		totalOrders = 500
	)

	p := newProcessor(numWorkers)

	expectedTotal := 0
	for i := 0; i < totalOrders; i++ {
		amount := i + 1
		expectedTotal += amount
		require.NoError(t, p.Submit(domain.Order{
			ID:     i,
			UserID: i % 10,
			Amount: amount,
		}))
	}

	p.Shutdown()

	actualTotal := 0
	for u := 0; u < 10; u++ {
		actualTotal += p.GetBalance(u)
	}
	assert.Equal(t, expectedTotal, actualTotal,
		"aggregate balance mismatch – orders were lost")
}

func TestGracefulShutdown(t *testing.T) {
	p := newProcessor(2)

	const n = 50
	for i := 0; i < n; i++ {
		require.NoError(t, p.Submit(domain.Order{ID: i, UserID: 1, Amount: 10}))
	}

	p.Shutdown()

	assert.Equal(t, n*10, p.GetBalance(1))
}

func TestDataRaceFreedom(t *testing.T) {
	t.Log("Data-race freedom is verified by running `go test -race`.")

	const workers = 6
	p := newProcessor(workers)

	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			_ = p.Submit(domain.Order{ID: id, UserID: id % 5, Amount: 1})
		}(i)
		go func(id int) {
			defer wg.Done()
			_ = p.GetBalance(id % 5)
		}(i)
	}

	wg.Wait()
	p.Shutdown()
}

func TestExample(t *testing.T) {
	balanceRepo := repository.NewInMemoryBalanceRepo()

	processor := usecase.NewProcessor(4, balanceRepo)
	processor.SetSleepRange(10*time.Millisecond, 20*time.Millisecond)

	orders := []domain.Order{
		{ID: 1, UserID: 100, Amount: 250},
		{ID: 2, UserID: 200, Amount: 130},
		{ID: 3, UserID: 100, Amount: 50},
	}
	for _, o := range orders {
		err := processor.Submit(o)
		require.NoError(t, err, "Submit should succeed before shutdown")
	}

	processor.Shutdown()

	assert.Equal(t, 300, processor.GetBalance(100), "user 100: 250+50")
	assert.Equal(t, 130, processor.GetBalance(200), "user 200: 130")
	assert.Equal(t, 0, processor.GetBalance(999), "unknown user")

	err := processor.Submit(domain.Order{ID: 99, UserID: 100, Amount: 10})
	assert.ErrorIs(t, err, domain.ErrProcessorShutdown)
}

type overlapRecorder struct {
	mu              sync.Mutex
	running         map[int]bool
	overlapDetected atomic.Bool
}

func (r *overlapRecorder) enter(userID int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running[userID] {
		r.overlapDetected.Store(true)
	}
	r.running[userID] = true
}

func (r *overlapRecorder) exit(userID int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.running[userID] = false
}

type recordingRepo struct {
	inner    domain.BalanceRepository
	recorder *overlapRecorder
}

func (r *recordingRepo) AddBalance(userID, amount int) {
	r.recorder.enter(userID)
	defer r.recorder.exit(userID)

	time.Sleep(20 * time.Millisecond)

	r.inner.AddBalance(userID, amount)
}

func (r *recordingRepo) GetBalance(userID int) int {
	return r.inner.GetBalance(userID)
}
