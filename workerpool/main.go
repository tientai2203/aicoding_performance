package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Job: 1 don hang can xu ly
type Job struct {
	ID     int
	Payload string
}

// Result: ket qua xu ly 1 job
type Result struct {
	JobID   int
	Output  string
	Err     error
	Took    time.Duration
	Worker  int
}

// workerPool: n worker an job tu jobs channel, tra result vao results channel
func workerPool(ctx context.Context, jobs <-chan Job, results chan<- Result, numWorkers int) {
	var wg sync.WaitGroup

	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					// context het han / bi cancel -> worker thoat
					fmt.Printf("Worker %d: nhan tin hieu dung, thoat\n", id)
					return
				case job, ok := <-jobs:
					if !ok {
						// channel dong -> het job, thoat
						return
					}
					start := time.Now()
					out, err := process(ctx, job)
					res := Result{
						JobID:  job.ID,
						Output: out,
						Err:    err,
						Took:   time.Since(start),
						Worker: id,
					}
					// ghi result cung respect context
					select {
					case results <- res:
					case <-ctx.Done():
						return
					}
				}
			}
		}(w)
	}

	// dong results channel khi tat ca worker xong
	go func() {
		wg.Wait()
		close(results)
	}()
}

// process: gia lap xu ly job — random thoi gian, random loi
func process(ctx context.Context, job Job) (string, error) {
	delay := time.Duration(50+rand.Intn(200)) * time.Millisecond

	// chia nho delay de check context lien tuc (khong block qua lau)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	elapsed := time.Duration(0)
	for elapsed < delay {
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("job %d bi huy: %w", job.ID, ctx.Err())
		case <-ticker.C:
			elapsed += 10 * time.Millisecond
		}
	}

	// 20% gia lap loi nghiep vu
	if rand.Intn(5) == 0 {
		return "", fmt.Errorf("job %d: loi nghiep vu (du lieu khong hop le)", job.ID)
	}
	return fmt.Sprintf("da xu ly '%s' trong %v", job.Payload, delay), nil
}

func main() {
	rand.Seed(time.Now().UnixNano())

	const numJobs = 12
	const numWorkers = 3

	// timeout toan bo he thong: 2 giay
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	jobs := make(chan Job, numJobs)      // buffered: producer khong block
	results := make(chan Result, numJobs)

	// spawn pool
	go workerPool(ctx, jobs, results, numWorkers)

	// producer: nap job vao channel
	go func() {
		defer close(jobs)
		for i := 1; i <= numJobs; i++ {
			select {
			case jobs <- Job{ID: i, Payload: fmt.Sprintf("don-hang-%02d", i)}:
			case <-ctx.Done():
				return
			}
		}
	}()

	// consumer: doc result cho den khi results dong
	var success, failed, cancelled int
	for res := range results {
		switch {
		case res.Err != nil && ctx.Err() != nil:
			cancelled++
			fmt.Printf("[HUY]    Job %02d (w%d): %v\n", res.JobID, res.Worker, res.Err)
		case res.Err != nil:
			failed++
			fmt.Printf("[LOI]    Job %02d (w%d): %v\n", res.JobID, res.Worker, res.Err)
		default:
			success++
			fmt.Printf("[OK]     Job %02d (w%d, %v): %s\n", res.JobID, res.Worker, res.Took, res.Output)
		}
	}

	fmt.Println("----------------------------------------")
	fmt.Printf("Tong ket: %d OK, %d loi, %d bi huy (con %d job chua vao pool)\n",
		success, failed, cancelled, numJobs-success-failed-cancelled)
}
