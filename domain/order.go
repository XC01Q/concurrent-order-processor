package domain

import "errors"

var ErrProcessorShutdown = errors.New("processor has been shut down")

type Order struct {
	ID     int
	UserID int
	Amount int
}

type BalanceRepository interface {
	AddBalance(userID, amount int)
	GetBalance(userID int) int
}

type OrderProcessor interface {
	Submit(order Order) error
	Shutdown()
	GetBalance(userID int) int
}
