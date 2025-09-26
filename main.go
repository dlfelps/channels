package main

import (
	"fmt"
	"io"
	"net/http"
	"time"
)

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

	fmt.Println("\n=== Baseline Results ===")
	fmt.Printf("Total time: %v\n", totalDuration)
	fmt.Printf("URLs scraped: %d/%d\n", successCount, len(urls))
	fmt.Printf("Total bytes: %d\n", totalBytes)
	fmt.Printf("Average time per URL: %v\n", totalDuration/time.Duration(len(urls)))
}

func scrapeURL(url string) (int64, error) {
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