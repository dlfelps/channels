package main

import (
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
	Index    int
	URL      string
	Bytes    int64
	Duration time.Duration
	Error    error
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
	collectedResults := make([]ScrapingResult, 0, len(urls))

	for result := range results {
		collectedResults = append(collectedResults, result)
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

	fmt.Println("\n=== Concurrent Results ===")
	fmt.Printf("Total time: %v\n", totalDuration)
	fmt.Printf("URLs scraped: %d/%d\n", successCount, len(urls))
	fmt.Printf("Total bytes: %d\n", totalBytes)
	fmt.Printf("Average time per URL: %v\n", totalDuration/time.Duration(len(urls)))
	fmt.Printf("Workers used: %d\n", numWorkers)
}

func worker(id int, jobs <-chan ScrapingJob, results chan<- ScrapingResult, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobs {
		fmt.Printf("Worker %d starting: %s\n", id, job.URL)

		start := time.Now()
		bytes, err := scrapeURLConcurrent(job.URL)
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

func scrapeURLConcurrent(url string) (int64, error) {
	// Add artificial delay to simulate slower network or processing
	time.Sleep(500 * time.Millisecond)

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