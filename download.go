package main

import (
	"bufio"
	"bytes"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

const (
	// downloadMaxFailures is the number of definite failures on the same
	// enclosure URL after which planDownloads stops queueing an episode
	// until the feed serves a different URL. Also used by --prune-stubs
	// when retiring dead Group C stubs.
	downloadMaxFailures = 3

	// minValidAudioBytes is the minimum size a downloaded file must have
	// before it is promoted to its final filename or accepted for ID3 tagging.
	minValidAudioBytes = 4096
)

var wget4xxRe = regexp.MustCompile(`ERROR 4([0-9]{2})\b`)

func md5Hex(s string) string {
	return fmt.Sprintf("%x", md5.Sum([]byte(s)))
}

// validateDownloadURL ensures rawURL is an http or https URL with a non-empty
// host and returns its trimmed form.
func validateDownloadURL(rawURL string) (string, error) {
	uStr := strings.TrimSpace(rawURL)
	u, err := url.Parse(uStr)
	if err != nil {
		return "", fmt.Errorf("invalid URL %q: %w", rawURL, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("unsupported URL scheme (must be http/https): %q", rawURL)
	}
	return uStr, nil
}

// partPathFor returns the temporary download path for finalPath in the same
// directory so os.Rename is atomic. The name intentionally omits "mp3" and
// has only one dash so directory scanners never mistake it for a podcast file.
func partPathFor(finalPath, hash string) string {
	h := strings.TrimSpace(hash)
	if h == "" {
		h = md5Hex(finalPath)
	}
	return filepath.Join(filepath.Dir(finalPath), ".part-"+h)
}

// wget exit statuses that mean the server answered and refused: 8 is "server
// issued an error response" (the status is in the output as "ERROR nnn"); 6
// is "username/password authentication failure", which is how wget reports a
// 401 or 407 — it prints no "ERROR 401" line for those, so the exit status is
// the only signal.
const (
	wgetExitAuthFailure = 6
	wgetExitServerError = 8
)

// isWgetDefinite4xx reports whether wget was refused with a client-error 4xx
// status: exit 6 (401/407), or exit 8 with a 4xx other than the transient 408
// Request Timeout and 429 Too Many Requests.
func isWgetDefinite4xx(err error, output string) bool {
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		return false
	}
	if exitErr.ExitCode() == wgetExitAuthFailure {
		return true
	}
	if exitErr.ExitCode() != wgetExitServerError {
		return false
	}
	matches := wget4xxRe.FindAllStringSubmatch(output, -1)
	if len(matches) == 0 {
		return false
	}
	// Check the last reported status (after any redirects).
	code := "4" + matches[len(matches)-1][1]
	return code != "408" && code != "429"
}

// oneLineSummary collapses multi-line command output into a concise single
// line suitable for logs and download_failures.last_error.
func oneLineSummary(output string) string {
	lines := strings.Split(strings.TrimSpace(output), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line != "" {
			return line
		}
	}
	return ""
}

// downloadEpisode fetches rawURL via wget into a temporary .part-<hash> file
// next to finalPath, validates size and content type, and atomically renames
// it to finalPath with mode 0666. On any error the temporary file is removed
// and finalPath is left untouched.
//
// definite is true when the failure is a definite refusal or invalid payload
// that should count toward downloadMaxFailures (invalid/non-http URL, a 4xx
// refusal per isWgetDefinite4xx, body under minValidAudioBytes, or text/*
// content type),
// and false for transient failures (DNS, timeouts, 5xx, local I/O errors).
func downloadEpisode(rawURL, finalPath, hash string) (definite bool, err error) {
	return downloadEpisodeWithOutput(rawURL, finalPath, hash, nil)
}

func downloadEpisodeWithOutput(rawURL, finalPath, hash string, progressCh chan<- string) (definite bool, err error) {
	cleanURL, err := validateDownloadURL(rawURL)
	if err != nil {
		return true, err
	}

	partPath := partPathFor(finalPath, hash)
	if err := os.Remove(partPath); err != nil && !os.IsNotExist(err) {
		return false, fmt.Errorf("remove stale part file %s: %w", partPath, err)
	}

	promoted := false
	defer func() {
		if !promoted {
			_ = os.Remove(partPath)
		}
	}()

	var output string
	var runErr error
	if progressCh == nil {
		cmd := exec.Command("wget", "--no-check-certificate", "--no-verbose", "-O", partPath, cleanURL)
		outBytes, err := cmd.CombinedOutput()
		output = string(outBytes)
		runErr = err
	} else {
		cmd := exec.Command("wget", "--no-check-certificate", "--progress=dot:giga", "-O", partPath, cleanURL)
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			return false, err
		}
		stderr, err := cmd.StderrPipe()
		if err != nil {
			return false, err
		}
		if err := cmd.Start(); err != nil {
			return false, err
		}

		var buf bytes.Buffer
		var mu sync.Mutex
		var wg sync.WaitGroup
		wg.Add(2)
		streamAndCapture := func(r io.Reader) {
			defer wg.Done()
			scanner := bufio.NewScanner(r)
			for scanner.Scan() {
				line := scanner.Text()
				mu.Lock()
				buf.WriteString(line)
				buf.WriteByte('\n')
				mu.Unlock()
				select {
				case progressCh <- line:
				default:
				}
			}
			if scanErr := scanner.Err(); scanErr != nil {
				select {
				case progressCh <- fmt.Sprintf("output error: %v", scanErr):
				default:
				}
			}
		}
		go streamAndCapture(stdout)
		go streamAndCapture(stderr)

		runErr = cmd.Wait()
		wg.Wait()
		output = buf.String()
	}

	if runErr != nil {
		def := isWgetDefinite4xx(runErr, output)
		summary := oneLineSummary(output)
		if summary != "" {
			return def, fmt.Errorf("wget %v: %s", runErr, summary)
		}
		return def, fmt.Errorf("wget %v", runErr)
	}

	info, err := os.Stat(partPath)
	if err != nil {
		return false, fmt.Errorf("stat downloaded file %s: %w", partPath, err)
	}
	if info.Size() < minValidAudioBytes {
		return true, fmt.Errorf("downloaded file too small (%d bytes < %d)", info.Size(), minValidAudioBytes)
	}

	f, err := os.Open(partPath)
	if err != nil {
		return false, fmt.Errorf("open downloaded file %s: %w", partPath, err)
	}
	var header [512]byte
	n, readErr := f.Read(header[:])
	f.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return false, fmt.Errorf("read downloaded file %s: %w", partPath, readErr)
	}
	contentType := http.DetectContentType(header[:n])
	if strings.HasPrefix(contentType, "text/") {
		return true, fmt.Errorf("unexpected content type %q", contentType)
	}

	if err := os.Rename(partPath, finalPath); err != nil {
		return false, fmt.Errorf("rename %s -> %s: %w", partPath, finalPath, err)
	}
	promoted = true

	if err := os.Chmod(finalPath, 0666); err != nil {
		return false, fmt.Errorf("chmod %s: %w", finalPath, err)
	}
	return false, nil
}

// plannedDownload is one pending episode returned by planDownloads.
type plannedDownload struct {
	episodeHash string
	filename    string
	url         string
	urlHash     string
	podcast     string
	title       string
}

// downloadPlannedPods downloads each episode in plan into the current working
// directory, logging per-episode errors and recording definite failures in
// download_failures without aborting the batch.
func downloadPlannedPods(podcastsDir string, plan []plannedDownload) {
	if len(plan) == 0 {
		return
	}
	curDir := getCwd()
	if curDir != podcastsDir {
		fmt.Printf("Note: current working dir is %s, which is where the podcasts will be saved into\n", curDir)
	}

	db, err := openDB(dbFileName)
	checkErr(err)
	defer db.Close()

	succeeded := 0
	failed := 0
	for _, item := range plan {
		definite, dlErr := downloadEpisode(item.url, item.filename, item.episodeHash)
		if dlErr != nil {
			failed++
			if definite {
				log.Printf("Download failed (definite): %s (%s): %v", item.filename, item.url, dlErr)
				if dbErr := recordDownloadFailure(db, item.episodeHash, item.urlHash, dlErr.Error()); dbErr != nil {
					log.Printf("warning: could not record download failure for %s: %v", item.episodeHash, dbErr)
				}
			} else {
				log.Printf("Download failed (transient, will retry): %s (%s): %v", item.filename, item.url, dlErr)
			}
			continue
		}
		succeeded++
		log.Printf("Downloaded %s", item.filename)
		if dbErr := clearDownloadFailure(db, item.episodeHash); dbErr != nil {
			log.Printf("warning: could not clear download failure for %s: %v", item.episodeHash, dbErr)
		}
	}
	log.Printf("Download pass complete: %d succeeded, %d failed", succeeded, failed)
}
