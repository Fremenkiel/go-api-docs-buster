package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

func main() {
	// 1. CLI Flags
	target := flag.String("u", "", "Target domain (example.com) or URL (https://api.example.com)")
	subWordlistPath := flag.String("w-sub", "", "Path to subdomain wordlist (required for 'sub' and 'auto' modes)")
	dirWordlistPath := flag.String("w-dir", "", "Path to directory wordlist (required for 'dir' and 'auto' modes)")
	mode := flag.String("m", "auto", "Scan mode: 'dir', 'sub', or 'auto' (chains both)")
	threads := flag.Int("t", 10, "Number of concurrent workers")
	timeout := flag.Int("timeout", 5, "HTTP timeout in seconds")
	userAgent := flag.String("a", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36", "User-Agent string")
	flag.Parse()

	if *target == "" {
		fmt.Println("Usage: go run main.go -u <target> [flags]")
		fmt.Println("Use -h for more information.")
		os.Exit(1)
	}

	// HTTP Client Setup
	client := &http.Client{
		Timeout: time.Duration(*timeout) * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	fmt.Println("================================================")
	fmt.Printf("Target:   %s\n", *target)
	fmt.Printf("Mode:     %s\n", *mode)
	fmt.Printf("Threads:  %d\n", *threads)
	fmt.Println("================================================")

	// 2. Execution Routing based on Mode
	switch *mode {
	case "sub":
		if *subWordlistPath == "" {
			fmt.Println("Error: Subdomain wordlist (-w-sub) is required for 'sub' mode")
			os.Exit(1)
		}
		subWords, _ := loadWordlist(*subWordlistPath)
		runScan(*target, subWords, "sub", *threads, client, *userAgent)

	case "dir":
		if *dirWordlistPath == "" {
			fmt.Println("Error: Directory wordlist (-w-dir) is required for 'dir' mode")
			os.Exit(1)
		}
		dirWords, _ := loadWordlist(*dirWordlistPath)
		runScan(*target, dirWords, "dir", *threads, client, *userAgent)

	case "auto":
		if *subWordlistPath == "" || *dirWordlistPath == "" {
			fmt.Println("Error: Both -w-sub and -w-dir are required for 'auto' mode")
			os.Exit(1)
		}
		
		subWords, _ := loadWordlist(*subWordlistPath)
		dirWords, _ := loadWordlist(*dirWordlistPath)

		// Step A: Scan Subdomains
		fmt.Println("\n[*] PHASE 1: Subdomain Discovery")
		foundSubs := runScan(*target, subWords, "sub", *threads, client, *userAgent)

		// Add the base domain to the list just in case docs are hosted on the root (e.g., example.com/docs)
		baseDomainURL := "https://" + *target
		foundSubs = append([]string{baseDomainURL}, foundSubs...)

		// Step B: Scan Directories for each discovered subdomain
		fmt.Println("\n[*] PHASE 2: Directory Discovery on Live Subdomains")
		for _, subURL := range foundSubs {
			fmt.Printf("\n--- Scanning Paths on: %s ---\n", subURL)
			runScan(subURL, dirWords, "dir", *threads, client, *userAgent)
		}

	default:
		fmt.Println("Error: Mode (-m) must be 'dir', 'sub', or 'auto'")
		os.Exit(1)
	}

	fmt.Println("\n================================================")
	fmt.Println("Scan Complete.")
}

// runScan manages the worker pool and returns a slice of successfully found URLs.
// This allows us to capture the output programmatically for chaining.
func runScan(target string, words []string, mode string, threads int, client *http.Client, userAgent string) []string {
	jobs := make(chan string, len(words))
	results := make(chan string)
	var wg sync.WaitGroup

	// Start Workers
	for i := 0; i < threads; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for word := range jobs {
				var fullURL string

				if mode == "sub" {
					host := fmt.Sprintf("%s.%s", word, target)
					// DNS check to avoid waiting for HTTP timeouts on dead domains
					_, err := net.LookupHost(host)
					if err != nil {
						continue 
					}
					fullURL = fmt.Sprintf("https://%s", host)
				} else {
					fullURL = fmt.Sprintf("%s/%s", strings.TrimSuffix(target, "/"), strings.TrimPrefix(word, "/"))
				}
				
				req, err := http.NewRequest("GET", fullURL, nil)
				if err != nil {
					continue
				}
				
				req.Header.Set("User-Agent", userAgent)
				
				resp, err := client.Do(req)
				if err != nil {
					continue
				}
				
				if resp.StatusCode >= 200 && resp.StatusCode < 400 {
					// Print immediately to the console for the user
					fmt.Printf("[+] Found: %d | %s\n", resp.StatusCode, fullURL)
					// Send raw URL to results channel for capturing
					results <- fullURL
				}
				
				resp.Body.Close()
			}
		}()
	}

	// Feed Jobs
	for _, word := range words {
		jobs <- word
	}
	close(jobs)

	// Closer Go-routine
	go func() {
		wg.Wait()
		close(results)
	}()

	// Collect Results
	var foundURLs []string
	for res := range results {
		foundURLs = append(foundURLs, res)
	}
	return foundURLs
}

// loadWordlist reads a text file and returns a slice of strings, ignoring empty lines
func loadWordlist(path string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("could not open wordlist: %w", err)
	}
	defer file.Close()

	var lines []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines, scanner.Err()
}
