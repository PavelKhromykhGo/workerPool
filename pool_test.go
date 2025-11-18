package workerpool

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Базовый кейс: все задачи выполняются ровно один раз.
func TestPool_BasicExecution(t *testing.T) {
	p, err := New(4, 16)
	require.NoError(t, err)

	const tasks = 100
	var counter int64

	ctx := context.Background()
	for i := 0; i < tasks; i++ {
		err := p.Submit(ctx, func() {
			atomic.AddInt64(&counter, 1)
		})
		require.NoError(t, err)
	}

	p.StopAndWait()

	require.Equal(t, int64(tasks), counter)
}

// Nil-task должен возвращать ErrNilTask и не падать.
func TestPool_NilTask(t *testing.T) {
	p, err := New(1, 1)
	require.NoError(t, err)
	defer p.StopAndWait()

	err = p.Submit(context.Background(), nil)
	require.ErrorIs(t, err, ErrNilTask)
}

// Submit после Stop должен возвращать ErrPoolClosed.
func TestPool_SubmitAfterStop(t *testing.T) {
	p, err := New(2, 4)
	require.NoError(t, err)

	p.Stop()

	err = p.Submit(context.Background(), func() {})
	require.ErrorIs(t, err, ErrPoolClosed)

	p.Stop()
	p.Wait()
}

// Submit учитывает context и может отмениться,
// если очередь/воркеры заблокированы.
func TestPool_SubmitContextCancel(t *testing.T) {
	p, err := New(1, 0)
	require.NoError(t, err)
	defer p.StopAndWait()

	started := make(chan struct{})
	blocked := make(chan struct{})

	err = p.Submit(context.Background(), func() {
		close(started)
		<-blocked
	})
	require.NoError(t, err)

	<-started

	timeoutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err = p.Submit(timeoutCtx, func() {})
	require.Error(t, err)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	close(blocked)
}

// StopAndWait дожидается выполнения уже принятых задач.
func TestPool_StopWaitDrainsQueue(t *testing.T) {
	p, err := New(2, 10)
	require.NoError(t, err)

	const tasks = 20
	var counter int64
	ctx := context.Background()
	for i := 0; i < tasks; i++ {
		err := p.Submit(ctx, func() {
			time.Sleep(time.Millisecond * 5)
			atomic.AddInt64(&counter, 1)
		})
		require.NoError(t, err)
	}

	p.StopAndWait()

	require.Equal(t, int64(tasks), counter)
}

// Много горутин одновременно вызывают Submit.
func TestPool_ConcurrentSubmit(t *testing.T) {
	p, err := New(4, 32)
	require.NoError(t, err)
	defer p.StopAndWait()

	const goroutines = 16
	const perGoroutine = 50

	var counter int64
	ctx := context.Background()

	done := make(chan struct{})

	for g := 0; g < goroutines; g++ {
		go func() {
			for i := 0; i < perGoroutine; i++ {
				err := p.Submit(ctx, func() {
					atomic.AddInt64(&counter, 1)
				})
				require.NoError(t, err)
			}
			done <- struct{}{}
		}()
	}
	for g := 0; g < goroutines; g++ {
		<-done
	}

	p.StopAndWait()

	require.Equal(t, int64(goroutines*perGoroutine), atomic.LoadInt64(&counter))
}
