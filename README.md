# workerpool

Небольшая реализация пула воркеров на Go. Пул ограничивает количество одновременно выполняемых задач, принимает задачи через `Submit`, умеет корректно останавливать воркеры и поддерживает отмену через контекст.

## Возможности
- Фиксированное количество воркеров и настраиваемая очередь.
- Безопасная отправка задач через `Submit` с поддержкой `context.Context`.
- Обработка ошибок для закрытого пула (`ErrPoolClosed`) и пустой задачи (`ErrNilTask`).
- Мягкая остановка: `Stop` запрещает новые задачи и закрывает очередь, а `Wait` дожидается завершения всех воркеров.

## Установка
Модуль находится в этом репозитории. Для использования в другом проекте добавьте его как зависимость:

```bash
go get github.com/PavelKhromykhGo/workerpool
```

## Быстрый старт
```go
package main

import (
    "context"
    "log"

    "github.com/your-username/workerpool"
)

func main() {
    // Создаём пул из 4 воркеров с очередью на 16 задач.
    p, err := workerpool.New(4, 16)
    if err != nil {
        log.Fatal(err)
    }
    defer p.StopAndWait()

    ctx := context.Background()
    for i := 0; i < 10; i++ {
        idx := i
        if err := p.Submit(ctx, func() {
            log.Printf("task %d done", idx)
        }); err != nil {
            log.Printf("submit failed: %v", err)
        }
    }

    // StopAndWait закроет приём новых задач и дождётся завершения текущих.
    p.StopAndWait()
}
```

## API
- `New(workers, queue int) (*Pool, error)` — создать пул. `workers > 0`, `queue >= 0`.
- `Submit(ctx context.Context, task func()) error` — поместить задачу в очередь. Возвращает:
    - `ctx.Err()`, если контекст отменён раньше отправки задачи;
    - `ErrPoolClosed`, если пул уже остановлен;
    - `ErrNilTask`, если передана `nil`-функция.
- `Stop()` — запрещает новые задачи и закрывает канал очереди. Повторные вызовы безопасны.
- `Wait()` — ожидает завершения всех воркеров.
- `StopAndWait()` — шорткат, эквивалент `Stop()` + `Wait()`.

## Тесты и бенчмарки
Запуск юнит-тестов:

```bash
go test ./...
```

Запуск бенчмарков из `pool_bench_test.go`:

```bash
go test -bench . -benchmem
```

## Требования
- Go 1.24 или новее (см. `go.mod`).
