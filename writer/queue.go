package writer

import (
	"container/list"
	"crypto/sha256"
	"sync"
	"time"

	"github.com/google/uuid"
)

// ===== Items =====

// item is a request on its way through the writer. It is suitable for one call of
// Submit. The queue owns arrived and place, and nobody changes the other fields, so
// an item is safe for concurrent use.
type item struct {
	// ===== Request =====
	Request                   // As the caller sent it
	hash    [sha256.Size]byte // The request hash
	txnID   uuid.UUID         // The transaction that it makes if it posts
	arrived time.Time         // When Submit put it into the queue

	// ===== Answer =====
	done chan outcome // Gets exactly one outcome after a batch took the item. It has room for it, so nobody waits.

	// ===== Queue =====
	place *list.Element // Nil unless it is waiting
}

// outcome is what became of an item. It is suitable for sending through a channel.
// It is a plain value, so copies are safe for concurrent use.
type outcome struct {
	answer Answer // Empty if there is an error
	err    error  // Nil if there is an answer
}

// ===== Queue =====

// queue holds the items that wait for a batch, in the order in which they arrived.
// It is suitable for many callers that put items in and one writer that takes them
// out. An item is taken, or it leaves, or the queue is closed under it, and never
// two of these. All methods are safe for concurrent use.
type queue struct {
	limit   int           // Items that can wait
	arrived chan struct{} // Has a value if an item came after the writer looked last. Room for one.

	mu      sync.Mutex // Guards the fields below, and place of every item
	waiting list.List  // Of *item
	closed  bool       // No more items
}

// newQueue returns an empty queue for limit items.
func newQueue(limit int) *queue {
	return &queue{limit: limit, arrived: make(chan struct{}, 1)}
}

// put adds it at the end and sets the time of its arrival. Returns ErrUnavailable
// if the queue is full or closed.
func (q *queue) put(it *item) error {
	// ===== STEP 1: Add =====
	q.mu.Lock()
	if q.closed || q.waiting.Len() >= q.limit {
		q.mu.Unlock()
		return ErrUnavailable
	}
	it.arrived = time.Now()
	it.place = q.waiting.PushBack(it)
	q.mu.Unlock()

	// ===== STEP 2: Wake the Writer =====
	select {
	case q.arrived <- struct{}{}:
	default: // It will look anyway
	}
	return nil
}

// leave removes it. Returns false if it isn't waiting anymore: a batch has it, or
// the queue was closed, and an outcome will come or is there.
func (q *queue) leave(it *item) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if it.place == nil {
		return false
	}
	q.waiting.Remove(it.place)
	it.place = nil
	return true
}

// first returns how many items wait, and when the first of them arrived.
func (q *queue) first() (int, time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.waiting.Len() == 0 {
		return 0, time.Time{}
	}
	return q.waiting.Len(), q.waiting.Front().Value.(*item).arrived
}

// take removes the first items, at most n, and returns them in their order.
func (q *queue) take(n int) []*item {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.remove(n)
}

// close refuses every later item, and returns the ones that were still waiting. It
// is idempotent — a second call returns none.
func (q *queue) close() []*item {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	return q.remove(q.waiting.Len())
}

// remove is take for a caller that holds the lock.
func (q *queue) remove(n int) []*item {
	items := make([]*item, 0, min(n, q.waiting.Len()))
	for len(items) < n && q.waiting.Len() > 0 {
		it := q.waiting.Remove(q.waiting.Front()).(*item)
		it.place = nil
		items = append(items, it)
	}
	return items
}
