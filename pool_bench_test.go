package workerpool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

// Один goroutine отправляет задачи в пул.
func BenchmarkPoolSubmit_SingleGoroutine(b *testing.B) {
	p, err := New(4, 1024)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer p.StopAndWait()

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := p.Submit(ctx, func() {})
		if err != nil {
			b.Fatalf("Submit: %v", err)
		}
	}
}

// Несколько goroutine параллельно вызывают Submit.
func BenchmarkPoolSubmit_MultiGoroutine(b *testing.B) {
	const submitters = 8

	p, err := New(4, 1024)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer p.StopAndWait()

	ctx := context.Background()

	b.ResetTimer()

	perG := b.N / submitters
	if perG == 0 {
		perG = 1
	}

	done := make(chan struct{}, submitters)

	for s := 0; s < submitters; s++ {
		go func() {
			for i := 0; i < perG; i++ {
				err := p.Submit(ctx, func() {})
				if err != nil {
					b.Fatalf("Submit: %v", err)
				}
			}
			done <- struct{}{}
		}()
	}

	for s := 0; s < submitters; s++ {
		<-done
	}
}

// Полный цикл: Submit + выполнение задач.
func BenchmarkPool_WorkThroughput(b *testing.B) {
	p, err := New(8, 1024)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer p.StopAndWait()

	var counter int64
	ctx := context.Background()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		err := p.Submit(ctx, func() {
			// Имитируем небольшую работу
			_ = atomic.AddInt64(&counter, 1)
		})
		if err != nil {
			b.Fatalf("Submit: %v", err)
		}
	}

	p.StopAndWait()

	if counter != int64(b.N) {
		b.Fatalf("expected %d tasks, got %d", b.N, counter)
	}
}

// Горутины без пула.
func BenchmarkDirectGoroutines(b *testing.B) {
	var counter int64
	var wg sync.WaitGroup

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			atomic.AddInt64(&counter, 1)
		}()
	}

	wg.Wait()

	if counter != int64(b.N) {
		b.Fatalf("expected %d tasks, got %d", b.N, counter)
	}
}
