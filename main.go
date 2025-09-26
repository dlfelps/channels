package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

type ScrapingJob struct {
	URL   string
	Index int
}

type ScrapingResult struct {
	Index     int
	URL       string
	Bytes     int64
	Duration  time.Duration
	Error     error
	TimedOut  bool
}

func main() {
	urls := []string{
		"https://jsonplaceholder.typicode.com/posts/1",
		"https://jsonplaceholder.typicode.com/posts/2",
		"https://jsonplaceholder.typicode.com/posts/3",
		"https://jsonplaceholder.typicode.com/users/1",
		"https://jsonplaceholder.typicode.com/users/2",
		"https://jsonplaceholder.typicode.com/albums/1",
		"https://jsonplaceholder.typicode.com/albums/2",
		"https://jsonplaceholder.typicode.com/photos/1",
		"https://jsonplaceholder.typicode.com/photos/2",
		"https://jsonplaceholder.typicode.com/comments/1",
	}

	fmt.Println("=== Web Scraper Performance Comparison ===\n")

	// Run serial implementation
	serialDuration, serialSuccess, serialTimeouts, serialBytes := runSerial(urls)

	fmt.Println()

	// Run concurrent implementation
	concurrentDuration, concurrentSuccess, concurrentTimeouts, concurrentBytes := runConcurrent(urls)

	fmt.Println()

	// Run timeout implementation
	timeoutDuration, timeoutSuccess, timeoutTimeouts, timeoutBytes := runTimeout(urls)

	// Display comparison table
	fmt.Println("\n=== Performance Comparison Table ===")
	fmt.Println("┌─────────────────┬─────────────┬─────────────┬─────────────┬─────────────┬─────────────┐")
	fmt.Println("│ Implementation  │ Total Time  │ Successful  │ Timeouts    │ Total Bytes │ Avg/URL     │")
	fmt.Println("├─────────────────┼─────────────┼─────────────┼─────────────┼─────────────┼─────────────┤")

	// Serial row
	serialAvg := serialDuration / time.Duration(len(urls))
	fmt.Printf("│ %-15s │ %11v │ %11s │ %11s │ %11d │ %11v │\n",
		"Serial", serialDuration, fmt.Sprintf("%d/%d", serialSuccess, len(urls)),
		fmt.Sprintf("%d/%d", serialTimeouts, len(urls)), serialBytes, serialAvg)

	// Concurrent row
	concurrentAvg := concurrentDuration / time.Duration(len(urls))
	fmt.Printf("│ %-15s │ %11v │ %11s │ %11s │ %11d │ %11v │\n",
		"Concurrent", concurrentDuration, fmt.Sprintf("%d/%d", concurrentSuccess, len(urls)),
		fmt.Sprintf("%d/%d", concurrentTimeouts, len(urls)), concurrentBytes, concurrentAvg)

	// Timeout row
	timeoutAvg := timeoutDuration / time.Duration(len(urls))
	fmt.Printf("│ %-15s │ %11v │ %11s │ %11s │ %11d │ %11v │\n",
		"Timeout", timeoutDuration, fmt.Sprintf("%d/%d", timeoutSuccess, len(urls)),
		fmt.Sprintf("%d/%d", timeoutTimeouts, len(urls)), timeoutBytes, timeoutAvg)

	fmt.Println("└─────────────────┴─────────────┴─────────────┴─────────────┴─────────────┴─────────────┘")

	// Performance improvements
	if serialDuration > 0 && concurrentDuration > 0 && timeoutDuration > 0 {
		concurrentSpeedup := float64(serialDuration) / float64(concurrentDuration)
		timeoutSpeedup := float64(serialDuration) / float64(timeoutDuration)
		fmt.Printf("\n=== Performance Improvements ===\n")
		fmt.Printf("Concurrent vs Serial: %.1fx faster (%.1f%% reduction)\n",
			concurrentSpeedup, (1-float64(concurrentDuration)/float64(serialDuration))*100)
		fmt.Printf("Timeout vs Serial:    %.1fx faster (%.1f%% reduction)\n",
			timeoutSpeedup, (1-float64(timeoutDuration)/float64(serialDuration))*100)
	}
}

func runSerial(urls []string) (time.Duration, int, int, int64) {
	fmt.Println("Starting serialized web scraper baseline...")
	start := time.Now()

	var totalBytes int64
	successCount := 0

	for i, url := range urls {
		fmt.Printf("Scraping %d/%d: %s\n", i+1, len(urls), url)

		startReq := time.Now()
		bytes, err := scrapeURL(url)
		duration := time.Since(startReq)

		if err != nil {
			fmt.Printf("  Error: %v (took %v)\n", err, duration)
		} else {
			totalBytes += bytes
			successCount++
			fmt.Printf("  Success: %d bytes (took %v)\n", bytes, duration)
		}
	}

	totalDuration := time.Since(start)

	fmt.Printf("\n=== Serial Results ===\n")
	fmt.Printf("Total time: %v\n", totalDuration)
	fmt.Printf("URLs scraped: %d/%d\n", successCount, len(urls))
	fmt.Printf("Total bytes: %d\n", totalBytes)
	fmt.Printf("Average time per URL: %v\n", totalDuration/time.Duration(len(urls)))

	return totalDuration, successCount, 0, totalBytes
}

func runConcurrent(urls []string) (time.Duration, int, int, int64) {
	fmt.Println("Starting concurrent web scraper with channels...")
	start := time.Now()

	// Create channels for jobs and results
	jobs := make(chan ScrapingJob, len(urls))
	results := make(chan ScrapingResult, len(urls))

	// Number of worker goroutines
	numWorkers := 5

	// Start worker goroutines
	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go worker(i, jobs, results, &wg)
	}

	// Send jobs to workers
	for i, url := range urls {
		jobs <- ScrapingJob{URL: url, Index: i + 1}
	}
	close(jobs)

	// Wait for all workers to finish
	go func() {
		wg.Wait()
		close(results)
	}()

	// Collect results
	var totalBytes int64
	successCount := 0

	for result := range results {
		if result.Error != nil {
			fmt.Printf("Worker processed %d/%d: %s - Error: %v (took %v)\n",
				result.Index, len(urls), result.URL, result.Error, result.Duration)
		} else {
			totalBytes += result.Bytes
			successCount++
			fmt.Printf("Worker processed %d/%d: %s - Success: %d bytes (took %v)\n",
				result.Index, len(urls), result.URL, result.Bytes, result.Duration)
		}
	}

	totalDuration := time.Since(start)

	fmt.Printf("\n=== Concurrent Results ===\n")
	fmt.Printf("Total time: %v\n", totalDuration)
	fmt.Printf("URLs scraped: %d/%d\n", successCount, len(urls))
	fmt.Printf("Total bytes: %d\n", totalBytes)
	fmt.Printf("Average time per URL: %v\n", totalDuration/time.Duration(len(urls)))
	fmt.Printf("Workers used: %d\n", numWorkers)

	return totalDuration, successCount, 0, totalBytes
}

func worker(id int, jobs <-chan ScrapingJob, results chan<- ScrapingResult, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobs {
		fmt.Printf("Worker %d starting: %s\n", id, job.URL)

		start := time.Now()
		bytes, err := scrapeURL(job.URL)
		duration := time.Since(start)

		results <- ScrapingResult{
			Index:    job.Index,
			URL:      job.URL,
			Bytes:    bytes,
			Duration: duration,
			Error:    err,
		}
	}
}

func scrapeURL(url string) (int64, error) {
	// Add variable artificial delay to simulate different response times
	var delay time.Duration
	switch {
	case strings.Contains(url, "photos") || strings.Contains(url, "comments"): // photos/1, photos/2, comments/1
		delay = 1000 * time.Millisecond // Slow - will definitely timeout with 300ms threshold
	case url[len(url)-1] == '2': // posts/2, users/2, albums/2
		delay = 200 * time.Millisecond // Medium - will succeed
	default: // posts/1, users/1, albums/1, posts/3
		delay = 100 * time.Millisecond // Fast - will succeed
	}

	time.Sleep(delay)

	resp, err := http.Get(url)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	bytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}

	return int64(len(bytes)), nil
}

func runTimeout(urls []string) (time.Duration, int, int, int64) {
	timeout := 300 * time.Millisecond
	fmt.Printf("Starting timeout web scraper (timeout: %v)...\n", timeout)
	start := time.Now()

	// Create channels for jobs and results
	jobs := make(chan ScrapingJob, len(urls))
	results := make(chan ScrapingResult, len(urls))

	// Number of worker goroutines
	numWorkers := 5

	// Start worker goroutines
	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go timeoutWorker(i, jobs, results, &wg, timeout)
	}

	// Send jobs to workers
	for i, url := range urls {
		jobs <- ScrapingJob{URL: url, Index: i + 1}
	}
	close(jobs)

	// Wait for all workers to finish
	go func() {
		wg.Wait()
		close(results)
	}()

	// Collect results
	var totalBytes int64
	successCount := 0
	timeoutCount := 0

	for result := range results {
		if result.TimedOut {
			timeoutCount++
			fmt.Printf("Worker processed %d/%d: %s - TIMEOUT (took %v)\n",
				result.Index, len(urls), result.URL, result.Duration)
		} else if result.Error != nil {
			fmt.Printf("Worker processed %d/%d: %s - Error: %v (took %v)\n",
				result.Index, len(urls), result.URL, result.Error, result.Duration)
		} else {
			totalBytes += result.Bytes
			successCount++
			fmt.Printf("Worker processed %d/%d: %s - Success: %d bytes (took %v)\n",
				result.Index, len(urls), result.URL, result.Bytes, result.Duration)
		}
	}

	totalDuration := time.Since(start)

	fmt.Printf("\n=== Timeout Results ===\n")
	fmt.Printf("Total time: %v\n", totalDuration)
	fmt.Printf("URLs scraped successfully: %d/%d\n", successCount, len(urls))
	fmt.Printf("URLs that timed out: %d/%d\n", timeoutCount, len(urls))
	fmt.Printf("Total bytes: %d\n", totalBytes)
	fmt.Printf("Average time per URL: %v\n", totalDuration/time.Duration(len(urls)))
	fmt.Printf("Workers used: %d\n", numWorkers)
	fmt.Printf("Timeout threshold: %v\n", timeout)

	return totalDuration, successCount, timeoutCount, totalBytes
}

func timeoutWorker(id int, jobs <-chan ScrapingJob, results chan<- ScrapingResult, wg *sync.WaitGroup, timeout time.Duration) {
	defer wg.Done()

	for job := range jobs {
		fmt.Printf("Worker %d starting: %s\n", id, job.URL)

		start := time.Now()
		bytes, timedOut, err := scrapeURLWithTimeout(job.URL, timeout)
		duration := time.Since(start)

		results <- ScrapingResult{
			Index:    job.Index,
			URL:      job.URL,
			Bytes:    bytes,
			Duration: duration,
			Error:    err,
			TimedOut: timedOut,
		}
	}
}

func scrapeURLWithTimeout(url string, timeout time.Duration) (int64, bool, error) {
	// Create a context with timeout
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// Create a channel to receive the result
	type result struct {
		bytes int64
		err   error
	}
	resultChan := make(chan result, 1)

	// Start the actual scraping in a goroutine
	go func() {
		// Add variable artificial delay to simulate different response times
		// Some URLs will be fast (under 300ms), others slow (over 300ms)
		var delay time.Duration
		switch {
		case strings.Contains(url, "photos") || strings.Contains(url, "comments"): // photos/1, photos/2, comments/1
			delay = 1000 * time.Millisecond // Slow - will definitely timeout with 300ms threshold
		case url[len(url)-1] == '2': // posts/2, users/2, albums/2
			delay = 200 * time.Millisecond // Medium - will succeed
		default: // posts/1, users/1, albums/1, posts/3
			delay = 100 * time.Millisecond // Fast - will succeed
		}

		time.Sleep(delay)

		req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
		if err != nil {
			resultChan <- result{0, err}
			return
		}

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			resultChan <- result{0, err}
			return
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			resultChan <- result{0, fmt.Errorf("HTTP %d", resp.StatusCode)}
			return
		}

		bytes, err := io.ReadAll(resp.Body)
		if err != nil {
			resultChan <- result{0, err}
			return
		}

		resultChan <- result{int64(len(bytes)), nil}
	}()

	// Wait for either the result or timeout
	select {
	case res := <-resultChan:
		return res.bytes, false, res.err
	case <-ctx.Done():
		return 0, true, nil // Timed out
	}
}