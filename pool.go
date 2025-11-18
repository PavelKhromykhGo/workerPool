package workerpool

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrPoolClosed = errors.New("workerpool: pool is closed")
	ErrNilTask    = errors.New("workerpool: task is nil")
)

type Pool struct {
	tasks chan func()

	wg sync.WaitGroup

	mu     sync.Mutex
	closed bool
}

func New(workers, queue int) (*Pool, error) {
	if workers <= 0 {
		return nil, errors.New("workerpool: number of workers must be >= 0")
	}
	if queue < 0 {
		return nil, errors.New("workerpool: queue size must be >= 0")
	}

	p := &Pool{
		tasks: make(chan func(), queue),
	}

	p.start(workers)
	return p, nil
}

func (p *Pool) start(workers int) {
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
}

func (p *Pool) worker() {
	defer p.wg.Done()

	for task := range p.tasks {
		if task == nil {
			continue
		}
		func() {
			defer func() {
				_ = recover()
			}()
			task()
		}()
	}
}

func (p *Pool) Submit(ctx context.Context, task func()) error {
	if task == nil {
		return ErrNilTask
	}
	if ctx == nil {
		ctx = context.Background()
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrPoolClosed
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.tasks <- task:
		return nil
	}
}

func (p *Pool) Stop() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.tasks)
	p.mu.Unlock()
}

func (p *Pool) Wait() {
	p.wg.Wait()
}

func (p *Pool) StopAndWait() {
	p.Stop()
	p.Wait()
}
