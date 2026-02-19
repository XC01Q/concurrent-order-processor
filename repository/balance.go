package repository

import "sync"

type userEntry struct {
	mu      sync.RWMutex
	balance int
}

type InMemoryBalanceRepo struct {
	mu      sync.RWMutex
	entries map[int]*userEntry
}

func NewInMemoryBalanceRepo() *InMemoryBalanceRepo {
	return &InMemoryBalanceRepo{
		entries: make(map[int]*userEntry),
	}
}

func (r *InMemoryBalanceRepo) getOrCreate(userID int) *userEntry {
	r.mu.RLock()
	e, ok := r.entries[userID]
	r.mu.RUnlock()
	if ok {
		return e
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if e, ok = r.entries[userID]; ok {
		return e
	}
	e = &userEntry{}
	r.entries[userID] = e
	return e
}

func (r *InMemoryBalanceRepo) AddBalance(userID, amount int) {
	e := r.getOrCreate(userID)
	e.mu.Lock()
	e.balance += amount
	e.mu.Unlock()
}

func (r *InMemoryBalanceRepo) GetBalance(userID int) int {
	r.mu.RLock()
	e, ok := r.entries[userID]
	r.mu.RUnlock()
	if !ok {
		return 0
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.balance
}
