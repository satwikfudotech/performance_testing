package main

import (
	"fmt"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/mem"
)

var (
	urls = []string{
		"https://www.bietdvg.edu",
		"https://www.bietdvg.edu/library",
		"https://www.bietdvg.edu/gallery",
	}
	totalRequests  = 100
	concurrency    = 100
	requestTimeout = 10 * time.Second
)

type stats struct {
	success       int32
	fail          int32
	totalRespTime int64
}

func main() {
	fmt.Println("Starting multi-URL load test...\n")

	// Map to hold stats per URL
	statsMap := make(map[string]*stats)
	for _, url := range urls {
		statsMap[url] = &stats{}
	}

	// Semaphore for concurrency
	sem := make(chan struct{}, concurrency)

	var wg sync.WaitGroup

	client := &http.Client{
		Timeout: requestTimeout,
	}

	startTest := time.Now()

	// Distribute total requests roughly equally over URLs
	reqPerURL := totalRequests / len(urls)

	for _, url := range urls {
		for i := 0; i < reqPerURL; i++ {
			wg.Add(1)
			sem <- struct{}{} // acquire slot

			go func(u string) {
				defer wg.Done()
				defer func() { <-sem }() // release slot

				startReq := time.Now()
				resp, err := client.Get(u)
				dur := time.Since(startReq).Milliseconds()

				atomic.AddInt64(&statsMap[u].totalRespTime, dur)

				if err != nil {
					atomic.AddInt32(&statsMap[u].fail, 1)
					return
				}
				defer resp.Body.Close()

				if resp.StatusCode >= 400 {
					atomic.AddInt32(&statsMap[u].fail, 1)
				} else {
					atomic.AddInt32(&statsMap[u].success, 1)
				}
			}(url)
		}
	}

	wg.Wait()
	totalElapsed := time.Since(startTest)

	// System stats
	cpuPercent, err := cpu.Percent(0, false)
	if err != nil || len(cpuPercent) == 0 {
		cpuPercent = []float64{0.0}
	}
	vmStat, err := mem.VirtualMemory()
	if err != nil {
		vmStat = &mem.VirtualMemoryStat{}
	}

	// Print summary per URL
	fmt.Println("\n--- Load Test Summary per URL ---")
	for _, url := range urls {
		s := statsMap[url]
		total := s.success + s.fail
		avgResp := int64(0)
		if total > 0 {
			avgResp = s.totalRespTime / int64(total)
		}
		fmt.Printf("\nURL: %s\n", url)
		fmt.Printf("  Requests Sent  : %d\n", total)
		fmt.Printf("  Success        : %d\n", s.success)
		fmt.Printf("  Failures       : %d\n", s.fail)
		fmt.Printf("  Avg Resp Time  : %d ms\n", avgResp)
	}

	// Print overall system and Go program stats
	fmt.Printf("\nTotal time: %v\n", totalElapsed)
	fmt.Printf("System CPU Usage: %.2f%%\n", cpuPercent[0])
	fmt.Printf("System RAM Usage: %.2f MiB used / %.2f MiB total\n",
		float64(vmStat.Used)/1024/1024, float64(vmStat.Total)/1024/1024)
	fmt.Printf("Goroutines Used: %d\n", runtime.NumGoroutine())
}
