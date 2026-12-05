package main // Declare the executable application package.
import (     // Import the packages required by the concurrent scraper.
	"crypto/sha256" // Provide stable hashes for resolving filename collisions.
	"errors"        // Provide error creation and inspection utilities.
	"fmt"           // Provide formatted output and error messages.
	"io"            // Provide stream-copying utilities.
	"log/slog"      // Provide structured logging with DEBUG-level support.
	"net/http"      // Provide HTTP client functionality.
	"net/url"       // Provide URL parsing and resolution functionality.
	"os"            // Provide filesystem operations.
	"path/filepath" // Provide cross-platform filesystem path operations.
	"strconv"       // Provide integer-to-string conversion.
	"strings"       // Provide string manipulation utilities.
	"sync"          // Provide mutexes and wait groups for concurrency control.
	"time"          // Provide timeouts, timestamps, and retry delays.

	"golang.org/x/net/html" // Provide HTML document parsing.
)       // Finish importing packages.
const ( // Define application configuration constants.
	OutputDirectory            = "PDFs"                                                                                                           // Define the directory where downloaded PDFs will be stored.
	RequestTimeout             = 15 * time.Minute                                                                                                 // Allow up to 15 minutes for an HTTP request.
	MaximumAttempts            = 3                                                                                                                // Define the maximum number of attempts for a failed request.
	MaximumConcurrentPages     = 5                                                                                                                // Limit the number of listing pages processed simultaneously.
	MaximumConcurrentDownloads = 10                                                                                                               // Limit the number of PDF downloads running simultaneously.
	UserAgent                  = "Mozilla/5.0 (X11; CrOS x86_64 14541.0.0) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36" // Define the HTTP user agent.
)                              // Finish defining configuration constants.
var manualPageURLs = []string{ // Define the manual listing pages to scrape.
	"https://www.bossplow.com/en/manuals/index/23",   // Add the first manual listing page.
	"https://www.bossplow.com/en/manuals/index/24",   // Add the second manual listing page.
	"https://www.bossplow.com/en/manuals/index/3",    // Add the third manual listing page.
	"https://www.bossplow.com/en/manuals/index/32",   // Add the fourth manual listing page.
	"https://www.bossplow.com/en/manuals/index/9",    // Add the fifth manual listing page.
	"https://www.bossplow.com/en/manuals/index/6",    // Add the sixth manual listing page.
	"https://www.bossplow.com/en/manuals/index/5",    // Add the seventh manual listing page.
	"https://www.bossplow.com/en/manuals/index/8",    // Add the eighth manual listing page.
	"https://www.bossplow.com/en/manuals/index/17",   // Add the ninth manual listing page.
	"https://www.bossplow.com/en/manuals/index/18",   // Add the tenth manual listing page.
	"https://www.bossplow.com/en/manuals/index/21",   // Add the eleventh manual listing page.
	"https://www.bossplow.com/en/manuals/index/22",   // Add the twelfth manual listing page.
	"https://www.bossplow.com/en/manuals/index/761",  // Add the thirteenth manual listing page.
	"https://www.bossplow.com/en/manuals/index/933",  // Add the fourteenth manual listing page.
	"https://www.bossplow.com/en/manuals/index/20",   // Add the fifteenth manual listing page.
	"https://www.bossplow.com/en/manuals/index/952",  // Add the sixteenth manual listing page.
	"https://www.bossplow.com/en/manuals/index/1346", // Add the seventeenth manual listing page.
	"https://www.bossplow.com/en/manuals/index/19",   // Add the eighteenth manual listing page.
	"https://www.bossplow.com/en/manuals/index/383",  // Add the nineteenth manual listing page.
	"https://www.bossplow.com/en/manuals/index/25",   // Add the twentieth manual listing page.
	"https://www.bossplow.com/en/manuals/index/26",   // Add the twenty-first manual listing page.
	"https://www.bossplow.com/en/manuals/index/27",   // Add the twenty-second manual listing page.
	"https://www.bossplow.com/en/manuals/index/28",   // Add the twenty-third manual listing page.
	"https://www.bossplow.com/en/manuals/index/29",   // Add the twenty-fourth manual listing page.
	"https://www.bossplow.com/en/manuals/index/30",   // Add the twenty-fifth manual listing page.
	"https://www.bossplow.com/en/manuals/index/31",   // Add the twenty-sixth manual listing page.
}                            // Finish defining manual listing pages.
type DownloadResult struct { // Define the result of an individual PDF download.
	URL      string // Store the PDF URL.
	FilePath string // Store the destination file path.
	Skipped  bool   // Indicate whether the PDF was skipped.
	Error    error  // Store any download error.
}                     // Finish defining the download result.
type Scraper struct { // Define the scraper application structure.
	Client              *http.Client        // Store the reusable concurrency-safe HTTP client.
	Logger              *slog.Logger        // Store the application logger.
	DiscoveredURLs      map[string]struct{} // Track URLs already discovered across listing workers.
	DownloadedURLs      map[string]struct{} // Track URLs already assigned to download workers.
	DestinationURLs     map[string]string   // Track which URL owns each destination filename.
	SuccessfulDownloads int                 // Count successful downloads.
	SkippedDownloads    int                 // Count skipped downloads.
	FailedDownloads     int                 // Count failed downloads.
	Mutex               sync.Mutex          // Protect shared maps and counters from concurrent access.
} // Finish defining the scraper structure.
func main() { // Define the application entry point.
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))                                                                                                                   // Create a timestamped DEBUG-level logger.
	scraper := &Scraper{Client: &http.Client{Timeout: RequestTimeout}, Logger: logger, DiscoveredURLs: make(map[string]struct{}), DownloadedURLs: make(map[string]struct{}), DestinationURLs: make(map[string]string)} // Initialize the scraper and its shared tracking maps.
	logger.Debug("Starting concurrent BOSS manual scraper", "page_workers", MaximumConcurrentPages, "download_workers", MaximumConcurrentDownloads)                                                                    // Log application startup and worker limits.
	if err := os.MkdirAll(OutputDirectory, 0755); err != nil {                                                                                                                                                         // Create the PDF output directory if it does not exist.
		logger.Error("Unable to create output directory", "directory", OutputDirectory, "error", err) // Log the directory creation failure.
		os.Exit(1)                                                                                    // Terminate the application when the output directory cannot be created.
	} // Finish checking output directory creation.
	scraper.Run()                                                                                                                                                                      // Execute the concurrent scraping workflow.
	scraper.Mutex.Lock()                                                                                                                                                               // Lock shared counters before reading the final summary.
	logger.Info("Scraping completed", "successful_downloads", scraper.SuccessfulDownloads, "skipped_downloads", scraper.SkippedDownloads, "failed_downloads", scraper.FailedDownloads) // Print the final download summary.
	scraper.Mutex.Unlock()                                                                                                                                                             // Release the shared counter lock.
} // Finish the application entry point.
func (scraper *Scraper) Run() { // Define the main concurrent scraping workflow.
	pageJobs := make(chan string)                                       // Create a channel that distributes listing page URLs to workers.
	pdfJobs := make(chan string)                                        // Create a channel that distributes unique PDF URLs to download workers.
	var pageWorkerGroup sync.WaitGroup                                  // Track completion of all listing page workers.
	var downloadWorkerGroup sync.WaitGroup                              // Track completion of all PDF download workers.
	var discoveredURLGroup sync.WaitGroup                               // Track completion of the listing page producer.
	for workerID := 1; workerID <= MaximumConcurrentPages; workerID++ { // Start the configured number of listing page workers.
		pageWorkerGroup.Add(1)  // Register this listing worker with the wait group.
		go func(workerID int) { // Run one listing page worker in its own goroutine.
			defer pageWorkerGroup.Done()                                               // Mark this listing worker as finished when it exits.
			scraper.Logger.Debug("Listing page worker started", "worker_id", workerID) // Log listing worker startup.
			for pageURL := range pageJobs {                                            // Receive listing page jobs until the channel is closed.
				scraper.Logger.Debug("Listing page worker processing job", "worker_id", workerID, "url", pageURL) // Log the assigned listing page.
				pdfURLs, err := scraper.FetchPDFLinks(pageURL)                                                    // Fetch and parse PDF links from this listing page.
				if err != nil {                                                                                   // Check whether the listing page failed.
					scraper.Logger.Error("Unable to process manual listing page", "worker_id", workerID, "url", pageURL, "error", err) // Log the listing page failure.
					continue                                                                                                           // Continue processing other listing page jobs.
				} // Finish handling listing page errors.
				scraper.Logger.Debug("PDF links extracted from listing page", "worker_id", workerID, "url", pageURL, "count", len(pdfURLs)) // Log the number of extracted PDF links.
				for _, pdfURL := range pdfURLs {                                                                                            // Process every PDF link discovered on this page.
					normalizedURL := NormalizeURL(pdfURL)                         // Normalize the URL before checking for duplicates.
					scraper.Mutex.Lock()                                          // Lock the discovered URL map before accessing it.
					_, alreadyDiscovered := scraper.DiscoveredURLs[normalizedURL] // Check whether another worker discovered this URL.
					if !alreadyDiscovered {                                       // Register the URL only when it is new.
						scraper.DiscoveredURLs[normalizedURL] = struct{}{} // Record the newly discovered PDF URL.
					} // Finish registering a newly discovered URL.
					scraper.Mutex.Unlock() // Release the discovered URL map lock.
					if alreadyDiscovered { // Check whether this URL was already discovered by another page worker.
						scraper.Logger.Debug("Ignoring duplicate discovered PDF URL", "worker_id", workerID, "url", normalizedURL) // Log the duplicate PDF URL.
						continue                                                                                                   // Do not enqueue a duplicate PDF URL.
					} // Finish checking discovered URL duplicates.
					pdfJobs <- normalizedURL                                                                     // Send the unique PDF URL to the download queue.
					scraper.Logger.Debug("Queued PDF for download", "worker_id", workerID, "url", normalizedURL) // Log the queued PDF URL.
				} // Finish processing the PDF links from this page.
			} // Finish receiving listing page jobs.
			scraper.Logger.Debug("Listing page worker stopped", "worker_id", workerID) // Log listing worker shutdown.
		}(workerID) // Start the listing worker with its unique worker ID.
	} // Finish starting listing page workers.
	for workerID := 1; workerID <= MaximumConcurrentDownloads; workerID++ { // Start the configured number of PDF download workers.
		downloadWorkerGroup.Add(1) // Register this download worker with the wait group.
		go func(workerID int) {    // Run one PDF download worker in its own goroutine.
			defer downloadWorkerGroup.Done()                                           // Mark this download worker as finished when it exits.
			scraper.Logger.Debug("PDF download worker started", "worker_id", workerID) // Log download worker startup.
			for pdfURL := range pdfJobs {                                              // Receive PDF download jobs until the channel is closed.
				scraper.Logger.Debug("PDF download worker processing job", "worker_id", workerID, "url", pdfURL) // Log the assigned PDF URL.
				result := scraper.DownloadPDF(pdfURL)                                                            // Download or skip the PDF assigned to this worker.
				scraper.Mutex.Lock()                                                                             // Lock shared counters before updating them.
				if result.Skipped {                                                                              // Check whether the PDF was already available locally.
					scraper.SkippedDownloads++ // Increment the skipped download counter.
				} else if result.Error != nil { // Check whether the download failed.
					scraper.FailedDownloads++ // Increment the failed download counter.
				} else { // Handle a successful PDF download.
					scraper.SuccessfulDownloads++ // Increment the successful download counter.
				} // Finish updating the appropriate download counter.
				scraper.Mutex.Unlock()   // Release the shared counter lock.
				if result.Error != nil { // Check whether the PDF download failed.
					scraper.Logger.Error("PDF download failed", "worker_id", workerID, "url", result.URL, "error", result.Error) // Log the download failure.
					continue                                                                                                     // Continue processing other PDF download jobs.
				} // Finish handling download errors.
				if result.Skipped { // Check whether the PDF was skipped.
					scraper.Logger.Info("PDF already exists; skipped download", "worker_id", workerID, "url", result.URL, "file", result.FilePath) // Log the skipped PDF.
					continue                                                                                                                       // Continue processing other PDF download jobs.
				} // Finish handling skipped downloads.
				scraper.Logger.Info("PDF downloaded successfully", "worker_id", workerID, "url", result.URL, "file", result.FilePath) // Log the successful PDF download.
			} // Finish receiving PDF download jobs.
			scraper.Logger.Debug("PDF download worker stopped", "worker_id", workerID) // Log download worker shutdown.
		}(workerID) // Start the download worker with its unique worker ID.
	} // Finish starting PDF download workers.
	discoveredURLGroup.Add(1) // Register the listing page producer with its wait group.
	go func() {               // Run the listing page URL producer in its own goroutine.
		defer discoveredURLGroup.Done()          // Mark the listing page producer as finished when it exits.
		for _, pageURL := range manualPageURLs { // Iterate through every configured listing page URL.
			pageJobs <- pageURL                                                // Submit the listing page URL to the page worker queue.
			scraper.Logger.Debug("Queued manual listing page", "url", pageURL) // Log the queued listing page URL.
		} // Finish submitting listing page URLs.
		close(pageJobs) // Signal listing workers that no more page jobs will be submitted.
	}() // Start the listing page producer.
	discoveredURLGroup.Wait()                                     // Wait until all listing page URLs have been submitted.
	pageWorkerGroup.Wait()                                        // Wait until all listing workers have finished discovering PDF URLs.
	close(pdfJobs)                                                // Signal download workers that no more PDF jobs will be submitted.
	downloadWorkerGroup.Wait()                                    // Wait until all PDF downloads have finished.
	scraper.Logger.Debug("All concurrent workers have completed") // Log completion of both worker pools.
} // Finish the concurrent scraping workflow.
func (scraper *Scraper) FetchPDFLinks(pageURL string) ([]string, error) { // Retrieve PDF links from a manual listing page.
	var response *http.Response                               // Declare the HTTP response variable.
	var requestError error                                    // Store the most recent listing request error.
	for attempt := 1; attempt <= MaximumAttempts; attempt++ { // Retry the listing page request when appropriate.
		request, err := http.NewRequest(http.MethodGet, pageURL, nil) // Create a fresh HTTP GET request for this attempt.
		if err != nil {                                               // Check whether request creation failed.
			return nil, fmt.Errorf("create listing request: %w", err) // Return the request creation error.
		} // Finish checking request creation.
		request.Header.Set("User-Agent", UserAgent)                                                // Set the scraper user agent.
		scraper.Logger.Debug("Requesting manual listing page", "url", pageURL, "attempt", attempt) // Log the listing page request attempt.
		response, requestError = scraper.Client.Do(request)                                        // Send the listing page HTTP request.
		if requestError == nil && response.StatusCode == http.StatusOK {                           // Check whether the request succeeded.
			break // Stop retrying after a successful response.
		} // Finish checking successful responses.
		if response != nil { // Check whether an HTTP response was received.
			statusCode := response.StatusCode                          // Preserve the status code before closing the response.
			response.Body.Close()                                      // Close the unsuccessful response body before retrying.
			if requestError == nil && !IsRetryableStatus(statusCode) { // Check whether the HTTP status is not retryable.
				return nil, fmt.Errorf("listing page returned non-retryable HTTP status %d", statusCode) // Return the non-retryable status error.
			} // Finish checking non-retryable HTTP statuses.
			if requestError == nil { // Check whether the failure was an HTTP status error.
				requestError = fmt.Errorf("listing page returned HTTP status %d", statusCode) // Store the HTTP status error.
			} // Finish storing the HTTP status error.
		} // Finish handling unsuccessful HTTP responses.
		if attempt == MaximumAttempts { // Check whether the maximum number of attempts has been reached.
			break // Stop retrying after the final attempt.
		} // Finish checking retry limits.
		scraper.Logger.Warn("Listing page request failed; retrying", "url", pageURL, "attempt", attempt, "error", requestError) // Log the failed listing page attempt.
		time.Sleep(time.Duration(attempt) * time.Second)                                                                        // Wait before retrying the listing page request.
	} // Finish retrying the listing page request.
	if requestError != nil { // Check whether all listing request attempts failed.
		return nil, fmt.Errorf("listing request failed after %d attempts: %w", MaximumAttempts, requestError) // Return the final listing request error.
	} // Finish checking listing request errors.
	defer response.Body.Close()                // Ensure the successful response body is closed.
	document, err := html.Parse(response.Body) // Parse the listing page HTML document.
	if err != nil {                            // Check whether HTML parsing failed.
		return nil, fmt.Errorf("parse listing page HTML: %w", err) // Return the HTML parsing error.
	} // Finish checking HTML parsing.
	baseURL, err := url.Parse(pageURL) // Parse the listing page URL for resolving relative links.
	if err != nil {                    // Check whether the listing page URL is invalid.
		return nil, fmt.Errorf("parse listing page URL: %w", err) // Return the URL parsing error.
	} // Finish checking the listing page URL.
	pdfURLs := make([]string, 0)    // Initialize the discovered PDF URL collection.
	var visit func(*html.Node)      // Declare the recursive HTML traversal function.
	visit = func(node *html.Node) { // Define the recursive HTML traversal function.
		if node.Type == html.ElementNode && node.Data == "a" { // Check whether the current HTML node is an anchor element.
			for _, attribute := range node.Attr { // Inspect the anchor element attributes.
				if attribute.Key != "href" { // Ignore attributes other than href.
					continue // Continue checking the remaining attributes.
				} // Finish checking the attribute name.
				referenceURL, parseErr := url.Parse(strings.TrimSpace(attribute.Val)) // Parse the hyperlink URL.
				if parseErr != nil {                                                  // Check whether the hyperlink URL is invalid.
					scraper.Logger.Debug("Ignoring invalid hyperlink", "href", attribute.Val, "error", parseErr) // Log the invalid hyperlink.
					continue                                                                                     // Continue checking the remaining attributes.
				} // Finish checking hyperlink parsing.
				resolvedURL := baseURL.ResolveReference(referenceURL)           // Resolve relative hyperlinks against the listing page URL.
				if !strings.EqualFold(filepath.Ext(resolvedURL.Path), ".pdf") { // Check whether the hyperlink points to a PDF file.
					continue // Ignore links that do not point to PDF files.
				} // Finish checking the PDF file extension.
				if resolvedURL.Scheme != "http" && resolvedURL.Scheme != "https" { // Check whether the PDF uses a supported HTTP scheme.
					continue // Ignore unsupported URL schemes.
				} // Finish checking the URL scheme.
				normalizedURL := NormalizeURL(resolvedURL.String())                                       // Normalize the resolved PDF URL.
				pdfURLs = append(pdfURLs, normalizedURL)                                                  // Add the URL to this page's results for global deduplication by the worker.
				scraper.Logger.Debug("Extracted PDF link", "page_url", pageURL, "pdf_url", normalizedURL) // Log the extracted PDF link.
			} // Finish inspecting anchor attributes.
		} // Finish checking the current HTML node.
		for child := node.FirstChild; child != nil; child = child.NextSibling { // Traverse the current node's child elements.
			visit(child) // Recursively inspect the child node.
		} // Finish traversing child elements.
	} // Finish defining the recursive HTML traversal function.
	visit(document)     // Start traversing the parsed HTML document.
	return pdfURLs, nil // Return the discovered PDF URLs.
} // Finish retrieving PDF links.
func (scraper *Scraper) DownloadPDF(pdfURL string) DownloadResult { // Download a PDF while avoiding unnecessary HTTP requests.
	parsedURL, err := url.Parse(pdfURL) // Parse the PDF URL.
	if err != nil {                     // Check whether the PDF URL is invalid.
		return DownloadResult{URL: pdfURL, Error: fmt.Errorf("parse PDF URL: %w", err)} // Return the URL parsing error.
	} // Finish checking PDF URL parsing.
	fileName := filepath.Base(parsedURL.Path)                 // Extract the PDF filename from the URL path.
	if fileName == "." || fileName == "/" || fileName == "" { // Check whether the URL contains a usable filename.
		return DownloadResult{URL: pdfURL, Error: errors.New("PDF URL does not contain a filename")} // Return an error for URLs without filenames.
	} // Finish checking the filename.
	fileName = SanitizeFileName(fileName)                                                                         // Remove unsafe characters from the destination filename.
	destinationPath := scraper.ReserveDestinationPath(pdfURL, fileName)                                           // Reserve a unique destination path safely across download workers.
	scraper.Logger.Debug("Checking local PDF before making HTTP request", "url", pdfURL, "file", destinationPath) // Log the local file check.
	if IsValidPDF(destinationPath) {                                                                              // Check whether a valid PDF already exists at the destination.
		return DownloadResult{URL: pdfURL, FilePath: destinationPath, Skipped: true} // Return without sending an HTTP request.
	} // Finish checking for an existing valid PDF.
	if _, statErr := os.Stat(destinationPath); statErr == nil { // Check whether an invalid file already occupies the destination path.
		scraper.Logger.Warn("Existing file is not a valid PDF and will be replaced", "file", destinationPath) // Log that the existing file is invalid.
	} else if !os.IsNotExist(statErr) { // Check whether the filesystem returned an unexpected error.
		return DownloadResult{URL: pdfURL, FilePath: destinationPath, Error: fmt.Errorf("inspect destination file: %w", statErr)} // Return the filesystem error.
	} // Finish checking the destination file.
	var lastError error                                       // Store the most recent download error.
	for attempt := 1; attempt <= MaximumAttempts; attempt++ { // Retry the PDF download when appropriate.
		request, requestCreationError := http.NewRequest(http.MethodGet, pdfURL, nil) // Create a fresh HTTP GET request for this attempt.
		if requestCreationError != nil {                                              // Check whether request creation failed.
			return DownloadResult{URL: pdfURL, FilePath: destinationPath, Error: fmt.Errorf("create PDF request: %w", requestCreationError)} // Return the request creation error.
		} // Finish checking request creation.
		request.Header.Set("User-Agent", UserAgent)                                                               // Set the scraper user agent.
		scraper.Logger.Debug("Starting PDF download", "url", pdfURL, "attempt", attempt, "file", destinationPath) // Log the PDF download attempt.
		response, requestError := scraper.Client.Do(request)                                                      // Send the PDF HTTP request.
		if requestError != nil {                                                                                  // Check whether the HTTP request failed.
			lastError = requestError // Store the request error.
		} else if response.StatusCode != http.StatusOK { // Check whether the server returned an unsuccessful HTTP status.
			lastError = fmt.Errorf("server returned HTTP status %d", response.StatusCode) // Store the HTTP status error.
			response.Body.Close()                                                         // Close the unsuccessful HTTP response body.
			if !IsRetryableStatus(response.StatusCode) {                                  // Check whether the HTTP status should be retried.
				break // Stop retrying non-retryable HTTP statuses.
			} // Finish checking retryable HTTP statuses.
		} else { // Handle a successful HTTP response.
			lastError = SavePDFResponse(response, destinationPath) // Save and validate the PDF response.
			response.Body.Close()                                  // Close the HTTP response body after saving.
			if lastError == nil {                                  // Check whether the PDF was saved successfully.
				return DownloadResult{URL: pdfURL, FilePath: destinationPath} // Return the successful download result.
			} // Finish checking successful PDF downloads.
		} // Finish handling the HTTP response.
		scraper.Logger.Warn("PDF download attempt failed", "url", pdfURL, "attempt", attempt, "error", lastError) // Log the failed download attempt.
		if attempt < MaximumAttempts {                                                                            // Check whether another attempt is available.
			time.Sleep(time.Duration(attempt) * time.Second) // Wait before retrying the PDF download.
		} // Finish checking retry availability.
	} // Finish retrying the PDF download.
	return DownloadResult{URL: pdfURL, FilePath: destinationPath, Error: fmt.Errorf("download failed after %d attempts: %w", MaximumAttempts, lastError)} // Return the final download failure.
} // Finish downloading a PDF.
func (scraper *Scraper) ReserveDestinationPath(pdfURL string, fileName string) string { // Reserve a unique destination path for a PDF URL.
	scraper.Mutex.Lock()                                                                                  // Lock the destination ownership map.
	defer scraper.Mutex.Unlock()                                                                          // Release the destination ownership map lock when this function returns.
	destinationPath := filepath.Join(OutputDirectory, fileName)                                           // Build the preferred destination path.
	if existingURL, exists := scraper.DestinationURLs[destinationPath]; exists && existingURL != pdfURL { // Check whether another URL already owns this filename.
		fileExtension := filepath.Ext(fileName)                                                                     // Extract the filename extension.
		fileStem := strings.TrimSuffix(fileName, fileExtension)                                                     // Extract the filename without its extension.
		urlHash := sha256.Sum256([]byte(pdfURL))                                                                    // Generate a stable hash from the PDF URL.
		destinationPath = filepath.Join(OutputDirectory, fileStem+"_"+fmt.Sprintf("%x", urlHash[:6])+fileExtension) // Add a URL-derived suffix using only permitted filename-stem characters.
		scraper.Logger.Debug("Resolved PDF filename collision", "url", pdfURL, "file", destinationPath)             // Log the resolved filename collision.
	} // Finish checking filename collisions.
	scraper.DestinationURLs[destinationPath] = pdfURL // Record ownership of the reserved destination path.
	return destinationPath                            // Return the unique destination path.
} // Finish reserving a destination path.
func SavePDFResponse(response *http.Response, destinationPath string) error { // Save an HTTP response as a validated PDF file.
	temporaryFile, err := os.CreateTemp(OutputDirectory, "download-*.tmp") // Create a temporary file inside the output directory.
	if err != nil {                                                        // Check whether temporary file creation failed.
		return fmt.Errorf("create temporary file: %w", err) // Return the temporary file creation error.
	} // Finish checking temporary file creation.
	temporaryPath := temporaryFile.Name()                      // Store the temporary file path.
	defer os.Remove(temporaryPath)                             // Remove the temporary file after this function finishes.
	writtenBytes, err := io.Copy(temporaryFile, response.Body) // Copy the HTTP response body into the temporary file.
	if err != nil {                                            // Check whether copying the response body failed.
		temporaryFile.Close()                            // Close the temporary file before returning.
		return fmt.Errorf("write PDF response: %w", err) // Return the response copying error.
	} // Finish checking response copying.
	if writtenBytes == 0 { // Check whether the response body was empty.
		temporaryFile.Close()                         // Close the empty temporary file.
		return errors.New("downloaded file is empty") // Reject the empty response.
	} // Finish checking the downloaded file size.
	if err := temporaryFile.Sync(); err != nil { // Flush the temporary file contents to disk.
		temporaryFile.Close()                             // Close the temporary file after a sync failure.
		return fmt.Errorf("sync temporary file: %w", err) // Return the synchronization error.
	} // Finish synchronizing the temporary file.
	if err := temporaryFile.Close(); err != nil { // Close the temporary file before validation and renaming.
		return fmt.Errorf("close temporary file: %w", err) // Return the close error.
	} // Finish closing the temporary file.
	if !IsValidPDF(temporaryPath) { // Check whether the downloaded content has a valid PDF signature.
		return errors.New("downloaded content does not contain a valid PDF signature") // Reject content that is not a PDF.
	} // Finish validating the PDF signature.
	if err := os.Rename(temporaryPath, destinationPath); err != nil { // Move the validated temporary file to its final destination.
		return fmt.Errorf("move PDF into destination: %w", err) // Return the file rename error.
	} // Finish moving the PDF file.
	return nil // Report that the PDF was saved successfully.
} // Finish saving the HTTP response.
func IsValidPDF(filePath string) bool { // Check whether a local file contains a PDF signature.
	file, err := os.Open(filePath) // Open the candidate PDF file.
	if err != nil {                // Check whether the file could not be opened.
		return false // Treat inaccessible files as invalid.
	} // Finish checking file opening.
	defer file.Close()                            // Ensure the file is closed after validation.
	fileInformation, err := file.Stat()           // Retrieve file metadata.
	if err != nil || fileInformation.Size() < 5 { // Check whether the file is too small or could not be inspected.
		return false // Reject empty or incomplete files.
	} // Finish checking file size.
	header := make([]byte, 5)                            // Allocate space for the PDF signature.
	if _, err := io.ReadFull(file, header); err != nil { // Read the first five bytes of the file.
		return false // Reject files whose headers cannot be read.
	} // Finish reading the file header.
	return string(header) == "%PDF-" // Accept the file only when it starts with the PDF signature.
} // Finish validating a local PDF file.
func NormalizeURL(rawURL string) string { // Normalize a URL for duplicate detection.
	parsedURL, err := url.Parse(rawURL) // Parse the supplied URL.
	if err != nil {                     // Check whether URL parsing failed.
		return rawURL // Return the original URL when parsing fails.
	} // Finish checking URL parsing.
	parsedURL.Fragment = ""                              // Remove the fragment because it does not identify a different HTTP resource.
	parsedURL.RawFragment = ""                           // Remove the encoded fragment as well.
	parsedURL.Scheme = strings.ToLower(parsedURL.Scheme) // Normalize the URL scheme.
	parsedURL.Host = strings.ToLower(parsedURL.Host)     // Normalize the URL hostname.
	return parsedURL.String()                            // Return the normalized URL.
} // Finish normalizing URLs.
func SanitizeFileName(fileName string) string { // Convert a source filename into a lowercase, underscore-separated PDF filename.
	fileName = filepath.Base(fileName)                       // Remove any directory components from the source filename.
	fileExtension := strings.ToLower(filepath.Ext(fileName)) // Extract and normalize the file extension.
	if fileExtension == ".pdf" {                             // Check whether the source filename has the expected PDF extension.
		fileName = strings.TrimSuffix(fileName, filepath.Ext(fileName)) // Remove the PDF extension before sanitizing the filename stem.
	} else { // Handle source filenames without a PDF extension.
		fileExtension = ".pdf" // Ensure the saved document has the standard PDF extension.
	} // Finish normalizing the extension.
	fileName = strings.ToLower(fileName)    // Convert the filename stem to lowercase.
	var sanitizedName strings.Builder       // Create a builder for the sanitized filename stem.
	previousCharacterWasUnderscore := false // Track underscores to prevent repeated underscores.
	for _, character := range fileName {    // Inspect every character in the source filename stem.
		if (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') { // Check whether the character is a permitted lowercase letter or digit.
			sanitizedName.WriteRune(character)     // Preserve permitted alphanumeric characters.
			previousCharacterWasUnderscore = false // Allow an underscore after this alphanumeric character.
		} else if !previousCharacterWasUnderscore && sanitizedName.Len() > 0 { // Replace an invalid character with one underscore when appropriate.
			sanitizedName.WriteRune('_')          // Add a single underscore separator.
			previousCharacterWasUnderscore = true // Prevent consecutive underscores.
		} // Finish handling the current source character.
	} // Finish sanitizing the filename stem.
	cleanName := strings.Trim(sanitizedName.String(), "_") // Remove leading and trailing underscores from the filename stem.
	if cleanName == "" {                                   // Check whether sanitization produced an empty filename stem.
		cleanName = "downloaded_" + strconv.FormatInt(time.Now().UnixNano(), 10) // Generate a valid fallback filename stem.
	} // Finish checking the sanitized filename stem.
	return cleanName + fileExtension // Return the valid filename stem with its separate PDF extension.
} // Finish sanitizing the filename.
func IsRetryableStatus(statusCode int) bool { // Determine whether an HTTP status should be retried.
	return statusCode == http.StatusRequestTimeout || statusCode == http.StatusTooManyRequests || statusCode >= 500 // Retry timeouts, rate limits, and server errors.
} // Finish checking retryable HTTP statuses.
