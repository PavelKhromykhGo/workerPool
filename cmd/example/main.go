package main

import (
	"context"
	"fmt"
	"time"
	"workerpool"
)

func main() {
	pool, err := workerpool.New(4, 8)
	if err != nil {
		panic(err)
	}

	ctx := context.Background()

	for i := 0; i < 20; i++ {
		i := i
		_ = pool.Submit(ctx, func() {
			fmt.Println("Processing task", i)
			time.Sleep(time.Millisecond * 100)
		})
	}
	pool.StopAndWait()
}
