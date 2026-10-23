package main

import (
	"fmt"
	"sync"
	"time"
)

func worker(id int, wg *sync.WaitGroup) {
	defer wg.Done()

	fmt.Printf("Worker %d: bat dau\n", id)
	time.Sleep(time.Duration(id) * 100 * time.Millisecond) // gia lap xu ly
	fmt.Printf("Worker %d: xong\n", id)
}

func main() {
	var wg sync.WaitGroup

	for i := 1; i <= 5; i++ {
		wg.Add(1)
		go worker(i, &wg)
	}

	wg.Wait()
	fmt.Println("Tat ca worker hoan thanh")
}
