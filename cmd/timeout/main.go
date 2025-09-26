package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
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

	// Set timeout to 300ms - shorter than our 500ms artificial delay
	// This will cause some requests to timeout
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
		go worker(i, jobs, results, &wg, timeout)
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

	fmt.Println("\n=== Timeout Results ===")
	fmt.Printf("Total time: %v\n", totalDuration)
	fmt.Printf("URLs scraped successfully: %d/%d\n", successCount, len(urls))
	fmt.Printf("URLs that timed out: %d/%d\n", timeoutCount, len(urls))
	fmt.Printf("Total bytes: %d\n", totalBytes)
	fmt.Printf("Average time per URL: %v\n", totalDuration/time.Duration(len(urls)))
	fmt.Printf("Workers used: %d\n", numWorkers)
	fmt.Printf("Timeout threshold: %v\n", timeout)
}

func worker(id int, jobs <-chan ScrapingJob, results chan<- ScrapingResult, wg *sync.WaitGroup, timeout time.Duration) {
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
		case url[len(url)-1] == '1' || url[len(url)-1] == '3': // posts/1, users/1, albums/1, posts/3
			delay = 200 * time.Millisecond // Fast - will succeed
		case url[len(url)-1] == '2': // posts/2, users/2, albums/2
			delay = 250 * time.Millisecond // Medium - will succeed
		default: // photos/1, photos/2, comments/1
			delay = 400 * time.Millisecond // Slow - will timeout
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