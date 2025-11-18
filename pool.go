package workerpool

import (
	"context"
	"errors"
	"sync"
)

// ErrPoolClosed возвращается, если попытаться отправить задачу
// после остановки пула.
var ErrPoolClosed = errors.New("workerpool: pool is closed")

// ErrNilTask возвращается, если в Submit передана nil-функция.
var ErrNilTask = errors.New("workerpool: task is nil")

// Pool — простой пул воркеров с очередью задач.
// Пул:
//   - ограничивает количество параллельно выполняемых задач;
//   - принимает задачи через Submit;
//   - поддерживает контекст отмены при ожидании места в очереди;
//   - завершает воркеров через Stop/StopAndWait.
type Pool struct {
	tasks chan func()

	wg sync.WaitGroup

	mu     sync.Mutex
	closed bool
}

// New создаёт новый пул с заданным количеством воркеров и размером очереди.
// workers > 0, queue >= 0.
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

// Submit ставит задачу в очередь на выполнение.
//   - Если контекст отменяется до постановки задачи — возвращается ctx.Err().
//   - Если пул уже остановлен — возвращается ErrPoolClosed.
//   - Если task == nil — возвращается ErrNilTask.
//
// Гарантия: Submit никогда не пишет в закрытый канал и не паникует.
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

// Stop запрещает приём новых задач и закрывает очередь.
// Все уже поставленные задачи будут выполнены.
// Повторные вызовы безопасны.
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

// Wait ожидает завершения всех воркеров.
// Предполагается вызывать после Stop.
func (p *Pool) Wait() {
	p.wg.Wait()
}

// StopAndWait — шорткат, эквивалентен p.Stop(); p.Wait().
func (p *Pool) StopAndWait() {
	p.Stop()
	p.Wait()
}
