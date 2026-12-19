package main

import (
	"bytes"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fakeMP3Payload(size int) []byte {
	buf := make([]byte, size)
	copy(buf, []byte("ID3\x03\x00\x00\x00\x00\x00\x00"))
	for i := 10; i < size; i++ {
		buf[i] = byte(i % 251)
	}
	return buf
}

func TestDownloadEpisodeHTTPResponses(t *testing.T) {
	validAudio := fakeMP3Payload(8192)
	tinyAudio := fakeMP3Payload(512)
	htmlBody := append([]byte("<!DOCTYPE html><html><body>Access denied"), bytes.Repeat([]byte(" "), 5000)...)
	htmlBody = append(htmlBody, []byte("</body></html>")...)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok.mp3":
			w.Header().Set("Content-Type", "audio/mpeg")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(validAudio)
		case "/notfound.mp3":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("not found"))
		case "/forbidden.mp3":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("forbidden"))
		case "/unauthorized.mp3":
			// wget reports a 401 as exit 6 with no "ERROR 401" line
			w.Header().Set("WWW-Authenticate", `Basic realm="private feed"`)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("unauthorized"))
		case "/toomany.mp3":
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte("slow down"))
		case "/servererr.mp3":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("oops"))
		case "/tiny.mp3":
			w.Header().Set("Content-Type", "audio/mpeg")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(tinyAudio)
		case "/html.mp3":
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(htmlBody)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	t.Run("200 valid audio succeeds and removes part file", func(t *testing.T) {
		dir := t.TempDir()
		hash := "deadbeef000000000000000000000001"
		finalPath := filepath.Join(dir, "Show-2026-01-01-Ep-"+hash+".mp3")
		partPath := partPathFor(finalPath, hash)

		// Pre-create a stale part file to verify it gets replaced cleanly.
		if err := os.WriteFile(partPath, []byte("stale"), 0666); err != nil {
			t.Fatal(err)
		}

		definite, err := downloadEpisode(srv.URL+"/ok.mp3", finalPath, hash)
		if err != nil {
			t.Fatalf("expected success, got definite=%v err=%v", definite, err)
		}
		if definite {
			t.Fatalf("expected definite=false on success")
		}
		got, err := os.ReadFile(finalPath)
		if err != nil {
			t.Fatalf("read final file: %v", err)
		}
		if !bytes.Equal(got, validAudio) {
			t.Fatalf("downloaded body mismatch: len=%d want=%d", len(got), len(validAudio))
		}
		if _, err := os.Stat(partPath); !os.IsNotExist(err) {
			t.Fatalf("expected part file %s to be gone, stat err=%v", partPath, err)
		}
	})

	failCases := []struct {
		name         string
		url          string
		wantDefinite bool
	}{
		{"404 not found", srv.URL + "/notfound.mp3", true},
		{"403 forbidden", srv.URL + "/forbidden.mp3", true},
		{"401 unauthorized (wget exit 6)", srv.URL + "/unauthorized.mp3", true},
		{"429 too many requests is transient", srv.URL + "/toomany.mp3", false},
		{"500 server error is transient", srv.URL + "/servererr.mp3", false},
		{"tiny body under 4096 bytes", srv.URL + "/tiny.mp3", true},
		{"html error page", srv.URL + "/html.mp3", true},
		{"non-http ftp url", "ftp://example.com/audio.mp3", true},
		{"non-http file url", "file:///etc/passwd", true},
		{"empty url", "", true},
	}

	for i, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			hash := fmt.Sprintf("deadbeef0000000000000000000000%02x", i+2)
			finalPath := filepath.Join(dir, "Show-2026-01-01-Ep-"+hash+".mp3")
			partPath := partPathFor(finalPath, hash)

			definite, err := downloadEpisode(tc.url, finalPath, hash)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if definite != tc.wantDefinite {
				t.Fatalf("definite = %v, want %v (err=%v)", definite, tc.wantDefinite, err)
			}
			if _, statErr := os.Stat(finalPath); !os.IsNotExist(statErr) {
				t.Fatalf("final file %s must not exist on failure, stat err=%v", finalPath, statErr)
			}
			if _, statErr := os.Stat(partPath); !os.IsNotExist(statErr) {
				t.Fatalf("part file %s must not be left behind on failure, stat err=%v", partPath, statErr)
			}
		})
	}
}

func TestPartPathNotMatchedByScanners(t *testing.T) {
	dir := t.TempDir()
	hash := "0123456789abcdef0123456789abcdef"
	finalPath := filepath.Join(dir, "My_Show-2026-01-02-My_Ep-"+hash+".mp3")
	partPath := partPathFor(finalPath, hash)
	if err := os.WriteFile(partPath, []byte("partial"), 0666); err != nil {
		t.Fatal(err)
	}

	if got := sensibleFilesInDir(dir).Cardinality(); got != 0 {
		t.Fatalf("sensibleFilesInDir matched part file %s", partPath)
	}
	if names, err := archiveCandidatesInDir(dir); err != nil || len(names) != 0 {
		t.Fatalf("archiveCandidatesInDir matched part file: names=%v err=%v", names, err)
	}
}

func TestTagSinglePodRejectsSmallFiles(t *testing.T) {
	dir := t.TempDir()
	smallFile := filepath.Join(dir, "stub.mp3")
	if err := os.WriteFile(smallFile, []byte("tiny"), 0666); err != nil {
		t.Fatal(err)
	}

	err := tagSinglePod(smallFile, "Title", "Album", "", "")
	if err == nil {
		t.Fatal("expected tagSinglePod to reject file under 4096 bytes")
	}
	if !strings.Contains(err.Error(), "too small") {
		t.Fatalf("unexpected error: %v", err)
	}
	data, _ := os.ReadFile(smallFile)
	if string(data) != "tiny" {
		t.Fatalf("stub file was modified: %q", string(data))
	}
}

func TestGenScriptLineEscapesSingleQuotes(t *testing.T) {
	maliciousURL := "https://example.com/a'$(id)'.mp3"
	line := genScriptLine(maliciousURL, "Show-2026-01-01-Ep-abc.mp3")
	wantURL := `'https://example.com/a'\''$(id)'\''.mp3'`
	if !strings.Contains(line, wantURL) {
		t.Fatalf("expected properly single-quote-escaped URL %s in %q", wantURL, line)
	}
}

func TestPlanDownloadsGiveUpAndResetOnURLChange(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	podTitle := "Flaky Show"
	epTitle := "Missing Episode"
	epHash := md5Hex(podTitle + epTitle)
	deadURL := "https://example.com/dead.mp3"
	deadURLHash := md5Hex(deadURL)

	_, err = db.Exec(`
		INSERT INTO episodes (
			title, published, first_seen, last_seen, podcast_title,
			podcastname_episodename_hash, file_url_hash, file
		) VALUES (?, '2026-06-01T00:00:00Z', ?, ?, ?, ?, ?, ?);`,
		epTitle, ts, ts, podTitle, epHash, deadURLHash, deadURL)
	if err != nil {
		t.Fatalf("insert episode: %v", err)
	}

	// Fewer than downloadMaxFailures attempts: still queued.
	for attempt := 1; attempt < downloadMaxFailures; attempt++ {
		if err := recordDownloadFailure(db, epHash, deadURLHash, "ERROR 404"); err != nil {
			t.Fatalf("recordDownloadFailure %d: %v", attempt, err)
		}
		plan := planDownloads([]string{tmpDir})
		if len(plan) != 1 || plan[0].episodeHash != epHash {
			t.Fatalf("after %d failures: expected episode still planned, got %+v", attempt, plan)
		}
	}

	// Reaching downloadMaxFailures on the same URL excludes it.
	if err := recordDownloadFailure(db, epHash, deadURLHash, "ERROR 404"); err != nil {
		t.Fatalf("recordDownloadFailure threshold: %v", err)
	}
	if plan := planDownloads([]string{tmpDir}); len(plan) != 0 {
		t.Fatalf("at threshold (%d failures): expected empty plan, got %+v", downloadMaxFailures, plan)
	}

	// When the feed refreshes episodes.file to a new URL, it becomes eligible again.
	newURL := "https://example.com/refreshed.mp3"
	if _, err := db.Exec(`UPDATE episodes SET file = ? WHERE podcastname_episodename_hash = ?;`, newURL, epHash); err != nil {
		t.Fatalf("update file url: %v", err)
	}
	plan := planDownloads([]string{tmpDir})
	if len(plan) != 1 || plan[0].url != newURL {
		t.Fatalf("after URL refresh: expected episode planned with %q, got %+v", newURL, plan)
	}
}

func TestDownloadPlannedPodsContinuesAfterFailureAndTracksDefiniteOnly(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	validAudio := fakeMP3Payload(8192)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/dead.mp3":
			w.WriteHeader(http.StatusNotFound)
		case "/flaky.mp3":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/good.mp3":
			w.Header().Set("Content-Type", "audio/mpeg")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(validAudio)
		}
	}))
	defer srv.Close()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	// Seed a prior failure row for the episode that will now succeed.
	goodHash := "cccccccccccccccccccccccccccccccc"
	if err := recordDownloadFailure(db, goodHash, md5Hex("https://old.example/x.mp3"), "old 404"); err != nil {
		t.Fatal(err)
	}

	deadHash := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	flakyHash := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	plan := []plannedDownload{
		{
			episodeHash: deadHash,
			filename:    "Show-2026-01-01-Dead-" + deadHash + ".mp3",
			url:         srv.URL + "/dead.mp3",
			urlHash:     md5Hex(srv.URL + "/dead.mp3"),
		},
		{
			episodeHash: flakyHash,
			filename:    "Show-2026-01-02-Flaky-" + flakyHash + ".mp3",
			url:         srv.URL + "/flaky.mp3",
			urlHash:     md5Hex(srv.URL + "/flaky.mp3"),
		},
		{
			episodeHash: goodHash,
			filename:    "Show-2026-01-03-Good-" + goodHash + ".mp3",
			url:         srv.URL + "/good.mp3",
			urlHash:     md5Hex(srv.URL + "/good.mp3"),
		},
	}

	downloadPlannedPods(tmpDir, plan)

	// Good episode downloaded despite earlier failures in the same batch.
	if _, err := os.Stat(filepath.Join(tmpDir, plan[2].filename)); err != nil {
		t.Fatalf("expected good episode file on disk: %v", err)
	}
	// Dead and flaky episodes left no stub files behind.
	for _, idx := range []int{0, 1} {
		if _, err := os.Stat(filepath.Join(tmpDir, plan[idx].filename)); !os.IsNotExist(err) {
			t.Fatalf("expected no stub file for %s", plan[idx].filename)
		}
	}

	failures := fetchDownloadFailures(dbFileName)
	if f, ok := failures[deadHash]; !ok || f.attempts != 1 {
		t.Fatalf("expected 1 counted failure for 404 episode, got %+v", failures[deadHash])
	}
	if _, ok := failures[flakyHash]; ok {
		t.Fatalf("503 failure must not be recorded in download_failures, got %+v", failures[flakyHash])
	}
	if _, ok := failures[goodHash]; ok {
		t.Fatalf("prior failure row must be cleared on success, got %+v", failures[goodHash])
	}
}
