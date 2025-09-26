# Go Channels Tutorial: From Serial to Concurrent Web Scraping

This repository demonstrates the power of Go channels through a practical web scraping example. We'll build three implementations that progressively showcase different concurrency patterns:

1. **Serial Processing** - Sequential baseline
2. **Concurrent Processing** - Worker pool with channels
3. **Timeout Handling** - Context-based timeouts with select statements

## Table of Contents

- [Quick Start](#quick-start)
- [Project Structure](#project-structure)
- [Implementation 1: Serial Processing](#implementation-1-serial-processing)
- [Implementation 2: Concurrent Processing with Channels](#implementation-2-concurrent-processing-with-channels)
- [Implementation 3: Timeout Handling with Select](#implementation-3-timeout-handling-with-select)
- [Performance Comparison](#performance-comparison)
- [Key Channel Patterns](#key-channel-patterns)
- [Running the Examples](#running-the-examples)

## Quick Start

```bash
# Clone and run all three implementations
git clone <repository-url>
cd channels
go run main.go
```

## Project Structure

```
channels/
├── cmd/
│   ├── serial/main.go      # Serial implementation
│   ├── concurrent/main.go  # Concurrent implementation
│   └── timeout/main.go     # Timeout implementation
├── main.go                 # Runs all three with comparison
├── go.mod                  # Go module definition
└── README.md               # This tutorial
```

## Implementation 1: Serial Processing

The baseline implementation processes URLs one at a time, sequentially.

### Key Characteristics
- Simple, synchronous execution
- No concurrency primitives needed
- Predictable execution order
- Total time = sum of all individual request times

### Code Example

```go
func runSerial(urls []string) (time.Duration, int, int, int64) {
    start := time.Now()
    var totalBytes int64
    successCount := 0

    for i, url := range urls {
        fmt.Printf("Scraping %d/%d: %s\n", i+1, len(urls), url)

        bytes, err := scrapeURL(url)
        if err != nil {
            fmt.Printf("  Error: %v\n", err)
        } else {
            totalBytes += bytes
            successCount++
            fmt.Printf("  Success: %d bytes\n", bytes)
        }
    }

    return time.Since(start), successCount, 0, totalBytes
}
```

### Artificial Delays
To simulate real-world network conditions, we use variable delays:

```go
func scrapeURL(url string) (int64, error) {
    var delay time.Duration
    switch {
    case strings.Contains(url, "photos") || strings.Contains(url, "comments"):
        delay = 1000 * time.Millisecond // Slow endpoints
    case url[len(url)-1] == '2':
        delay = 200 * time.Millisecond  // Medium endpoints
    default:
        delay = 100 * time.Millisecond  // Fast endpoints
    }

    time.Sleep(delay)
    // ... HTTP request logic
}
```

## Implementation 2: Concurrent Processing with Channels

This implementation uses **channels** and **goroutines** to process multiple URLs simultaneously.

### Key Channel Concepts Demonstrated

#### 1. Job Distribution Channel
```go
jobs := make(chan ScrapingJob, len(urls))

// Send work to channel
for i, url := range urls {
    jobs <- ScrapingJob{URL: url, Index: i + 1}
}
close(jobs) // Signal no more work
```

#### 2. Result Collection Channel
```go
results := make(chan ScrapingResult, len(urls))

// Workers send results back
results <- ScrapingResult{
    Index: job.Index,
    URL:   job.URL,
    Bytes: bytes,
    Error: err,
}
```

#### 3. Worker Pool Pattern
```go
func worker(id int, jobs <-chan ScrapingJob, results chan<- ScrapingResult, wg *sync.WaitGroup) {
    defer wg.Done()

    for job := range jobs {  // Receive jobs until channel closed
        fmt.Printf("Worker %d starting: %s\n", id, job.URL)

        bytes, err := scrapeURL(job.URL)

        results <- ScrapingResult{
            Index: job.Index,
            URL:   job.URL,
            Bytes: bytes,
            Error: err,
        }
    }
}
```

#### 4. Channel Direction Restrictions
- `jobs <-chan ScrapingJob` - Receive-only channel
- `results chan<- ScrapingResult` - Send-only channel

This prevents workers from accidentally closing or sending to the wrong channel.

#### 5. Coordination with WaitGroup
```go
var wg sync.WaitGroup
for i := 0; i < numWorkers; i++ {
    wg.Add(1)
    go worker(i, jobs, results, &wg)
}

// Close results channel when all workers finish
go func() {
    wg.Wait()
    close(results)
}()
```

### Performance Benefits
- **Parallel execution**: Multiple requests happen simultaneously
- **Resource utilization**: Better CPU and I/O usage
- **Scalability**: Easy to adjust worker count

## Implementation 3: Timeout Handling with Select

The most advanced implementation adds **timeout handling** using Go's `context` package and `select` statements.

### Key Concepts Demonstrated

#### 1. Context with Timeout
```go
func scrapeURLWithTimeout(url string, timeout time.Duration) (int64, bool, error) {
    ctx, cancel := context.WithTimeout(context.Background(), timeout)
    defer cancel()

    // Context automatically cancels after timeout duration
}
```

#### 2. Channel-based Result Communication
```go
type result struct {
    bytes int64
    err   error
}
resultChan := make(chan result, 1)

// Start work in goroutine
go func() {
    // ... do actual work
    resultChan <- result{bytes, err}
}()
```

#### 3. Select Statement for Racing Channels
```go
select {
case res := <-resultChan:
    return res.bytes, false, res.err  // Work completed
case <-ctx.Done():
    return 0, true, nil               // Timeout occurred
}
```

The `select` statement waits for **whichever channel operation completes first**:
- If `resultChan` receives data first → work completed successfully
- If `ctx.Done()` receives data first → timeout occurred

#### 4. Non-blocking Channel Operations
The `select` statement enables non-blocking communication:

```go
select {
case msg := <-ch:
    // Handle message
default:
    // Do something else if no message available
}
```

#### 5. Context Cancellation
```go
req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
if err != nil {
    return
}

resp, err := http.DefaultClient.Do(req)
// If context times out, request automatically cancels
```

### Timeout Configuration
```go
timeout := 300 * time.Millisecond

// URLs with 1000ms delay will timeout
// URLs with 100-200ms delay will succeed
```

## Performance Comparison

Running all three implementations with 10 URLs:

```
=== Performance Comparison Table ===
┌─────────────────┬─────────────┬─────────────┬─────────────┬─────────────┬─────────────┐
│ Implementation  │ Total Time  │ Successful  │ Timeouts    │ Total Bytes │ Avg/URL     │
├─────────────────┼─────────────┼─────────────┼─────────────┼─────────────┼─────────────┤
│ Serial          │  4.6544918s │       10/10 │        0/10 │        2676 │ 465.44918ms │
│ Concurrent      │  1.2472743s │       10/10 │        0/10 │        2676 │ 124.72743ms │
│ Timeout         │  516.6802ms │        7/10 │        3/10 │        2010 │  51.66802ms │
└─────────────────┴─────────────┴─────────────┴─────────────┴─────────────┴─────────────┘

=== Performance Improvements ===
Concurrent vs Serial: 3.7x faster (73.2% reduction)
Timeout vs Serial:    9.0x faster (88.9% reduction)
```

### Analysis

#### Serial Implementation
- **Total time**: 4.65 seconds
- **Behavior**: Waits for each request to complete before starting the next
- **Use case**: Simple scenarios where order matters

#### Concurrent Implementation
- **Total time**: 1.25 seconds (3.7x faster)
- **Behavior**: All requests run in parallel, waits for slowest to complete
- **Use case**: When you need all results and can wait for slow operations

#### Timeout Implementation
- **Total time**: 517ms (9.0x faster)
- **Behavior**: Abandons slow requests, returns quickly
- **Timeouts**: 3/10 URLs timed out (photos and comments endpoints)
- **Use case**: When responsiveness is more important than completeness

## Key Channel Patterns

### 1. Fan-Out (Job Distribution)
```go
jobs := make(chan Job)

// Send work to multiple workers
for _, work := range workItems {
    jobs <- work
}
close(jobs)
```

### 2. Fan-In (Result Collection)
```go
results := make(chan Result)

// Multiple workers send to same channel
for i := 0; i < numWorkers; i++ {
    go worker(jobs, results)
}
```

### 3. Select for Timeouts
```go
select {
case result := <-workDone:
    // Handle success
case <-time.After(timeout):
    // Handle timeout
}
```

### 4. Select for Non-blocking Operations
```go
select {
case data := <-ch:
    // Process data
default:
    // Channel was empty, do other work
}
```

### 5. Channel Closing Patterns
```go
// Producer closes when done sending
close(jobs)

// Consumer detects closure
for job := range jobs {
    // Process until channel closed
}

// Check if channel is closed
select {
case val, ok := <-ch:
    if !ok {
        // Channel is closed
    }
default:
    // Channel empty but not closed
}
```

## Running the Examples

### Individual Implementations
```bash
# Serial version
go run cmd/serial/main.go

# Concurrent version
go run cmd/concurrent/main.go

# Timeout version
go run cmd/timeout/main.go
```

### All Implementations with Comparison
```bash
# Runs all three and shows comparison table
go run main.go
```

### Build and Run
```bash
# Build individual binaries
go build -o serial cmd/serial/main.go
go build -o concurrent cmd/concurrent/main.go
go build -o timeout cmd/timeout/main.go

# Run binaries
./serial
./concurrent
./timeout
```

## Key Takeaways

1. **Channels enable elegant concurrency** - They provide type-safe communication between goroutines

2. **Select statements enable powerful patterns** - Timeouts, non-blocking operations, and channel racing

3. **Context enables cancellation** - Cooperative cancellation across goroutine boundaries

4. **Different patterns for different needs**:
   - **Serial**: Simple, predictable, but slow
   - **Concurrent**: Fast parallel processing
   - **Timeout**: Fast and resilient, trades completeness for responsiveness

5. **Channel directions improve safety** - Receive-only and send-only channels prevent misuse

6. **Proper channel closing is crucial** - Always close channels to signal completion

This tutorial demonstrates how Go's concurrency primitives enable building robust, performant, and maintainable concurrent systems. Channels and select statements are powerful tools that make concurrent programming both safe and expressive.