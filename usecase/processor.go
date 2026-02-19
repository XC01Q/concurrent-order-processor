package usecase

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"unsafe"

	"github.com/paul/concurrent-order-processor/domain"
)

// defaultChannelBuffer is the per-worker channel buffer size.
// A moderate buffer reduces blocking on Submit without excessive memory use.
const defaultChannelBuffer = 256

type Processor struct {
	repo     domain.BalanceRepository
	channels []chan domain.Order
	wg       sync.WaitGroup
	shutdown atomic.Bool
	submitMu sync.RWMutex
	minSleep time.Duration
	maxSleep time.Duration
}

func NewProcessor(numWorkers int, repo domain.BalanceRepository) *Processor {
	p := &Processor{
		repo:     repo,
		channels: make([]chan domain.Order, numWorkers),
		minSleep: 50 * time.Millisecond,
		maxSleep: 200 * time.Millisecond,
	}

	for i := 0; i < numWorkers; i++ {
		p.channels[i] = make(chan domain.Order, defaultChannelBuffer)
		p.wg.Add(1)
		go p.worker(p.channels[i])
	}

	return p
}

func (p *Processor) worker(ch <-chan domain.Order) {
	defer p.wg.Done()
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(uintptr(unsafe.Pointer(&ch)))))

	for order := range ch {
		p.processOrder(order, rng)
	}
}

func (p *Processor) processOrder(order domain.Order, rng *rand.Rand) {
	delta := int64(p.maxSleep - p.minSleep)
	if delta <= 0 {
		delta = 1
	}
	sleepDuration := p.minSleep + time.Duration(rng.Int63n(delta))
	time.Sleep(sleepDuration)

	p.repo.AddBalance(order.UserID, order.Amount)
}

func (p *Processor) Submit(order domain.Order) error {
	p.submitMu.RLock()
	defer p.submitMu.RUnlock()

	if p.shutdown.Load() {
		return domain.ErrProcessorShutdown
	}

	idx := order.UserID % len(p.channels)
	if idx < 0 {
		idx += len(p.channels)
	}

	p.channels[idx] <- order
	return nil
}

func (p *Processor) Shutdown() {
	p.shutdown.Store(true)

	p.submitMu.Lock()
	for _, ch := range p.channels {
		close(ch)
	}
	p.submitMu.Unlock()

	p.wg.Wait()
}

func (p *Processor) GetBalance(userID int) int {
	return p.repo.GetBalance(userID)
}

func (p *Processor) SetSleepRange(min, max time.Duration) {
	p.minSleep = min
	p.maxSleep = max
}
