package main

import (
	"crypto/md5"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/bogem/id3v2/v2"
	mapset "github.com/deckarep/golang-set"
	"golang.org/x/text/encoding/charmap"
)

// TestCheckDependencies tests checkDependencies
// and also that the python interpreter path contains python
func TestCheckDependencies(t *testing.T) {
	gotStatus, gotPythonPath, gotEyeD3Path := checkDependencies(true)
	wantStatus := true

	if gotStatus != wantStatus || !strings.Contains(gotPythonPath, "python") || len(gotEyeD3Path) == 0 {
		t.Errorf("got status %+v, wanted status %+v", gotStatus, wantStatus)
		t.Errorf("got python path %+v, got eyeD3 path %+v", gotPythonPath, gotEyeD3Path)
	}
}

// TestCleanText tests cleanText with a couple of strings with less usual characters
func TestCleanText(t *testing.T) {
	s := "How €200bn of 'dirty money' flowed through a Danish bank Album: Behind the Money Genre: Podcast"
	want := "How e200bn of 'dirty money' flowed through a Danish bank Album: Behind the Money Genre: Podcast"
	got := cleanText(s, 1000)

	if got != want {
		t.Errorf("got %q, wanted %q", got, want)
	}

	s = "Is Turkey about to see the end of the Erdoğan era?"
	want = "Is Turkey about to see the end of the Erdogan era?"
	got = cleanText(s, 1000)

	if got != want {
		t.Errorf("got %q, wanted %q", got, want)
	}

	// Thin spaces (U+2009), as the FT uses around an ellipsis, are not in
	// ISO-8859-1 and used to make tag.Save() blow up with
	// "encoding: rune not supported by encoding"
	s = "Mohammed:\u2009prophet, trader\u2009.\u2009.\u2009.\u2009and capitalist?"
	want = "Mohammed: prophet, trader . . . and capitalist?"
	got = cleanText(s, len(s))

	if got != want {
		t.Errorf("got %q, wanted %q", got, want)
	}
}

// TestCleanTextIsEncodable checks cleanText only ever returns text that can be
// written into an ISO-8859-1 (id3v2.3) text frame, whatever we throw at it
func TestCleanTextIsEncodable(t *testing.T) {
	cases := []string{
		"Mohammed:\u2009prophet, trader\u2009.\u2009.\u2009.\u2009and capitalist?",
		"\u4e2d\u6587 podcast episode about \u65e5\u672c\u8a9e",
		"Money Clinic \u2014 the \u20bd rouble, the \u20a9 won and the \u20b9 rupee",
		"A very long title with a multi-byte rune \u5b57 right on the truncation boundary",
	}

	for _, s := range cases {
		for _, maxLength := range []int{len(s), 20, 41} {
			got := cleanText(s, maxLength)

			if !utf8.ValidString(got) {
				t.Errorf("cleanText(%q, %d) returned invalid UTF-8: %q", s, maxLength, got)
			}

			if _, err := charmap.ISO8859_1.NewEncoder().String(got); err != nil {
				t.Errorf("cleanText(%q, %d) = %q which is not ISO-8859-1 encodable: %s", s, maxLength, got, err)
			}
		}
	}
}

func TestIsHttpError(t *testing.T) {
	err := fmt.Errorf("http error: 403 Forbidden")
	got := isHttpError(err)
	want := true
	if got != want {
		t.Errorf("got %v, wanted %v", got, want)
	}

	err = fmt.Errorf("http error: 500 Internal Server Error")
	got = isHttpError(err)
	want = true
	if got != want {
		t.Errorf("got %v, wanted %v", got, want)
	}

	err = fmt.Errorf("some random error")
	got = isHttpError(err)
	want = false
	if got != want {
		t.Errorf("got %v, wanted %v", got, want)
	}
}

func TestGetCwdReturnsProcessWorkingDirectory(t *testing.T) {
	tmpDir := useTempWorkingDir(t)

	got, err := filepath.EvalSymlinks(getCwd())
	if err != nil {
		t.Fatalf("EvalSymlinks(getCwd): %v", err)
	}
	want, err := filepath.EvalSymlinks(tmpDir)
	if err != nil {
		t.Fatalf("EvalSymlinks(tmpDir): %v", err)
	}
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestInteractiveAndNonInteractiveFilenamesMatch(t *testing.T) {
	now := time.Date(2025, 2, 3, 4, 5, 6, 0, time.UTC)
	podcastTitle := "Example Podcast"
	episodeTitle := "Episode 42"
	hash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+episodeTitle)))

	published := "2024-01-05T10:11:12Z"
	firstSeen := "2024-01-06T12:00:00Z"
	interactiveDate := episodeTimestamp(published, firstSeen, now).Format("2006-01-02")
	interactiveFilename := buildEpisodeFilenameWithHash(podcastTitle, episodeTitle, interactiveDate, hash)
	nonInteractiveFilename := buildNonInteractiveFilename(podcastTitle, episodeTitle, published, hash)
	if interactiveFilename != nonInteractiveFilename {
		t.Fatalf("published: got %q, want %q", interactiveFilename, nonInteractiveFilename)
	}

	published = ""
	interactiveDate = episodeTimestamp(published, firstSeen, now).Format("2006-01-02")
	interactiveFilename = buildEpisodeFilenameWithHash(podcastTitle, episodeTitle, interactiveDate, hash)
	nonInteractiveFilename = buildNonInteractiveFilename(podcastTitle, episodeTitle, firstSeen, hash)
	if interactiveFilename != nonInteractiveFilename {
		t.Fatalf("first_seen: got %q, want %q", interactiveFilename, nonInteractiveFilename)
	}
}

func TestHashFromFilenameValid(t *testing.T) {
	// Standard filename: PodTitle-2024-01-02-EpTitle-abc123.mp3
	// After "." → "-": PodTitle-2024-01-02-EpTitle-abc123-mp3
	// Split: [PodTitle, 2024, 01, 02, EpTitle, abc123, mp3]
	hash, tt, err := hashFromFilename("PodTitle-2024-01-02-EpTitle-abc123.mp3")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if hash != "abc123" {
		t.Fatalf("got hash %q, want %q", hash, "abc123")
	}
	if tt != "EpTitle" {
		t.Fatalf("got transformedTitle %q, want %q", tt, "EpTitle")
	}
}

func TestHashFromFilenameErrors(t *testing.T) {
	cases := []struct {
		name     string
		filename string
	}{
		{"no dashes or dots", "nodashes"},
		{"single dot only", "nodashes.mp3"}, // becomes "nodashes-mp3" → 2 parts
		{"one dash only", "one-dash"},       // 2 parts
		{"empty string", ""},                // 1 part
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := hashFromFilename(tc.filename)
			if err == nil {
				t.Fatalf("expected error for filename %q, got nil", tc.filename)
			}
		})
	}
}

func TestScanLocalPodFiles(t *testing.T) {
	dir := t.TempDir()

	// Valid podcast files (5 dashes in name, contains mp3)
	validFiles := []string{
		"PodTitle-2024-01-02-EpTitle-abc123.mp3",
		"Another_Pod-2024-06-15-Some_Episode-def456.mp3",
	}

	// Files that should be skipped
	invalidFiles := []string{
		"._PodTitle-2024-01-02-EpTitle-hidden.mp3", // starts with ._
		"wrong-dashes.mp3",                         // not 5 dashes
		"no-mp3-2024-01-02-title-hash.txt",         // no mp3
		"readme.txt",                               // not a podcast
	}

	for _, f := range append(validFiles, invalidFiles...) {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("fake"), 0666); err != nil {
			t.Fatalf("create file %s: %v", f, err)
		}
	}

	hashSet, filenamesSet, ttsInFileNames, hashesToTT, ttToHashes := scanLocalPodFiles([]string{dir})

	// Should have exactly 2 valid files
	if filenamesSet.Cardinality() != 2 {
		t.Fatalf("got %d filenames, want 2", filenamesSet.Cardinality())
	}
	for _, f := range validFiles {
		if !filenamesSet.Contains(f) {
			t.Errorf("expected %q in filenamesSet", f)
		}
	}

	// Should have 2 distinct hashes
	if hashSet.Cardinality() != 2 {
		t.Fatalf("got %d hashes, want 2", hashSet.Cardinality())
	}
	if !hashSet.Contains("abc123") {
		t.Error("expected hash abc123 in hashSet")
	}
	if !hashSet.Contains("def456") {
		t.Error("expected hash def456 in hashSet")
	}

	// Transformed titles
	if ttsInFileNames.Cardinality() != 2 {
		t.Fatalf("got %d transformed titles, want 2", ttsInFileNames.Cardinality())
	}

	// Map correctness
	if hashesToTT["abc123"] != "EpTitle" {
		t.Errorf("hashesToTT[abc123] = %q, want EpTitle", hashesToTT["abc123"])
	}
	if ttToHashes["EpTitle"] != "abc123" {
		t.Errorf("ttToHashes[EpTitle] = %q, want abc123", ttToHashes["EpTitle"])
	}
	if hashesToTT["def456"] != "Some_Episode" {
		t.Errorf("hashesToTT[def456] = %q, want Some_Episode", hashesToTT["def456"])
	}
}

func TestScanLocalPodFilesEmptyDir(t *testing.T) {
	dir := t.TempDir()
	hashSet, filenamesSet, ttsInFileNames, _, _ := scanLocalPodFiles([]string{dir})

	if hashSet.Cardinality() != 0 {
		t.Errorf("expected 0 hashes, got %d", hashSet.Cardinality())
	}
	if filenamesSet.Cardinality() != 0 {
		t.Errorf("expected 0 filenames, got %d", filenamesSet.Cardinality())
	}
	if ttsInFileNames.Cardinality() != 0 {
		t.Errorf("expected 0 transformed titles, got %d", ttsInFileNames.Cardinality())
	}
}

func TestMatchByTransformedTitle(t *testing.T) {
	candidates := mapset.NewSet()
	candidates.Add("hash1")
	candidates.Add("hash2")
	candidates.Add("hash3")

	// Note: parameter is named ttToHashes but is used as hash→title in the function
	hashToTT := map[string]string{
		"hash1": "Episode_One",
		"hash2": "Episode_Two",
		"hash3": "Episode_Three",
	}

	// Local filenames — Episode_One appears as substring
	filenamesSlice := []interface{}{
		"SomePod-2024-01-02-Episode_One-oldhash.mp3",
	}

	// Transformed titles present in local filenames (backwards compat pass)
	ttsInFileNames := mapset.NewSet()
	ttsInFileNames.Add("Episode_Three")

	matchByTransformedTitle(candidates, hashToTT, filenamesSlice, ttsInFileNames)

	// hash1: removed by substring match (Episode_One is in filename)
	if candidates.Contains("hash1") {
		t.Error("hash1 should have been removed by substring match")
	}
	// hash2: no match, should remain
	if !candidates.Contains("hash2") {
		t.Error("hash2 should remain (no match)")
	}
	// hash3: removed by exact title match in ttsInFileNames
	if candidates.Contains("hash3") {
		t.Error("hash3 should have been removed by exact title match")
	}
}

func TestMatchByTransformedTitleEmptyCandidates(t *testing.T) {
	candidates := mapset.NewSet()
	hashToTT := map[string]string{}
	filenamesSlice := []interface{}{"some-2024-01-02-file-hash.mp3"}
	ttsInFileNames := mapset.NewSet()

	// Should not panic on empty candidates
	matchByTransformedTitle(candidates, hashToTT, filenamesSlice, ttsInFileNames)

	if candidates.Cardinality() != 0 {
		t.Errorf("expected 0 candidates, got %d", candidates.Cardinality())
	}
}

func TestGenerateDownloadListKeepsNewEpisodesWithCollidingTransformedTitles(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	podcastTitle := "Numbers Show"
	oldTitle := "Episode 235"
	newTitle := "Episode 236"

	oldEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+oldTitle)))
	newEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+newTitle)))
	oldFileURL := "https://example.com/235.mp3"
	newFileURL := "https://example.com/236.mp3"
	oldFileURLHash := fmt.Sprintf("%x", md5.Sum([]byte(oldFileURL)))
	newFileURLHash := fmt.Sprintf("%x", md5.Sum([]byte(newFileURL)))

	oldFilename := buildEpisodeFilenameWithHash(podcastTitle, oldTitle, "2024-01-01", oldEpisodeHash)
	if err := os.WriteFile(filepath.Join(tmpDir, oldFilename), []byte("existing"), 0666); err != nil {
		t.Fatalf("write existing file: %v", err)
	}

	_, err = db.Exec(`
		INSERT INTO episodes (
			title, published, first_seen, last_seen, podcast_title,
			podcastname_episodename_hash, file_url_hash, file
		) VALUES
			(?, ?, ?, ?, ?, ?, ?, ?),
			(?, ?, ?, ?, ?, ?, ?, ?)
		;`,
		oldTitle, "2024-01-01T00:00:00Z", ts, ts, podcastTitle, oldEpisodeHash, oldFileURLHash, oldFileURL,
		newTitle, "2024-01-02T00:00:00Z", ts, ts, podcastTitle, newEpisodeHash, newFileURLHash, newFileURL,
	)
	if err != nil {
		t.Fatalf("insert episodes: %v", err)
	}

	generateDownloadList(tmpDir, []string{tmpDir})

	scriptPath := filepath.Join(tmpDir, "download_pods.sh")
	script, err := os.ReadFile(scriptPath)
	if err != nil {
		t.Fatalf("read download script: %v", err)
	}

	scriptText := string(script)
	if !strings.Contains(scriptText, newFileURL) {
		t.Fatalf("expected download script to include new episode URL %q, got %q", newFileURL, scriptText)
	}
	if strings.Contains(scriptText, oldFileURL) {
		t.Fatalf("expected download script to exclude existing episode URL %q, got %q", oldFileURL, scriptText)
	}
}

func TestLegacyURLHashFilenamesExcludedFromDownloadList(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	podcastTitle := "Legacy Show"
	legacyTitle := "Old Episode"
	freshTitle := "New Episode"

	legacyEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+legacyTitle)))
	freshEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+freshTitle)))
	legacyURL := "https://example.com/old.mp3"
	freshURL := "https://example.com/new.mp3"
	legacyURLHash := fmt.Sprintf("%x", md5.Sum([]byte(legacyURL)))
	freshURLHash := fmt.Sprintf("%x", md5.Sum([]byte(freshURL)))

	// The legacy episode exists on disk under the old filename scheme:
	// named with the file-URL hash, not the episode hash.
	legacyFilename := buildEpisodeFilenameWithHash(podcastTitle, legacyTitle, "2020-01-01", legacyURLHash)
	if err := os.WriteFile(filepath.Join(tmpDir, legacyFilename), []byte("existing"), 0666); err != nil {
		t.Fatalf("write legacy file: %v", err)
	}

	// A new-scheme file must also be present, otherwise the transformed-title
	// fallback kicks in and masks the hash-matching path under test.
	otherTitle := "Other Episode"
	otherEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+otherTitle)))
	otherURL := "https://example.com/other.mp3"
	otherURLHash := fmt.Sprintf("%x", md5.Sum([]byte(otherURL)))
	otherFilename := buildEpisodeFilenameWithHash(podcastTitle, otherTitle, "2023-01-01", otherEpisodeHash)
	if err := os.WriteFile(filepath.Join(tmpDir, otherFilename), []byte("existing"), 0666); err != nil {
		t.Fatalf("write other file: %v", err)
	}

	_, err = db.Exec(`
		INSERT INTO episodes (
			title, published, first_seen, last_seen, podcast_title,
			podcastname_episodename_hash, file_url_hash, file
		) VALUES
			(?, ?, ?, ?, ?, ?, ?, ?),
			(?, ?, ?, ?, ?, ?, ?, ?),
			(?, ?, ?, ?, ?, ?, ?, ?)
		;`,
		legacyTitle, "2020-01-01T00:00:00Z", ts, ts, podcastTitle, legacyEpisodeHash, legacyURLHash, legacyURL,
		otherTitle, "2023-01-01T00:00:00Z", ts, ts, podcastTitle, otherEpisodeHash, otherURLHash, otherURL,
		freshTitle, "2024-01-02T00:00:00Z", ts, ts, podcastTitle, freshEpisodeHash, freshURLHash, freshURL,
	)
	if err != nil {
		t.Fatalf("insert episodes: %v", err)
	}

	generateDownloadList(tmpDir, []string{tmpDir})

	script, err := os.ReadFile(filepath.Join(tmpDir, "download_pods.sh"))
	if err != nil {
		t.Fatalf("read download script: %v", err)
	}
	text := string(script)
	if !strings.Contains(text, freshURL) {
		t.Fatalf("expected fresh URL %q in download script, got %q", freshURL, text)
	}
	if strings.Contains(text, legacyURL) {
		t.Fatalf("expected legacy-named episode URL %q to be EXCLUDED from download script, got %q", legacyURL, text)
	}
}

func TestLegacyURLHashInArchiveRegistryExcludedFromDownloadList(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	podcastTitle := "Legacy Archive Show"
	archivedTitle := "Archived Legacy Episode"
	freshTitle := "Fresh Episode"

	archivedEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+archivedTitle)))
	freshEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+freshTitle)))
	archivedURL := "https://example.com/archived-legacy.mp3"
	freshURL := "https://example.com/fresh.mp3"
	archivedURLHash := fmt.Sprintf("%x", md5.Sum([]byte(archivedURL)))
	freshURLHash := fmt.Sprintf("%x", md5.Sum([]byte(freshURL)))

	if _, err := db.Exec(`
		INSERT INTO episodes (
			title, published, first_seen, last_seen, podcast_title,
			podcastname_episodename_hash, file_url_hash, file
		) VALUES
			(?, ?, ?, ?, ?, ?, ?, ?),
			(?, ?, ?, ?, ?, ?, ?, ?)
		;`,
		archivedTitle, "2020-01-01T00:00:00Z", ts, ts, podcastTitle, archivedEpisodeHash, archivedURLHash, archivedURL,
		freshTitle, "2024-01-02T00:00:00Z", ts, ts, podcastTitle, freshEpisodeHash, freshURLHash, freshURL,
	); err != nil {
		t.Fatalf("insert episodes: %v", err)
	}

	// Registering a legacy-named archived file stores the URL hash parsed
	// from its filename, not the episode hash.
	if _, err := db.Exec(`
		INSERT INTO archived_episodes (podcastname_episodename_hash, archived_path, archived_at)
		VALUES (?, ?, ?)
		;`, archivedURLHash, "/some/archive/path/archived-legacy.mp3", ts); err != nil {
		t.Fatalf("insert archived row: %v", err)
	}

	generateDownloadList(tmpDir, []string{tmpDir})

	script, err := os.ReadFile(filepath.Join(tmpDir, "download_pods.sh"))
	if err != nil {
		t.Fatalf("read script: %v", err)
	}
	text := string(script)
	if !strings.Contains(text, freshURL) {
		t.Fatalf("expected fresh URL %q in download script, got %q", freshURL, text)
	}
	if strings.Contains(text, archivedURL) {
		t.Fatalf("expected legacy-hash archived URL %q to be EXCLUDED from download script, got %q", archivedURL, text)
	}
}

func TestScanLocalPodFilesUnionsAcrossPaths(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()

	if err := os.WriteFile(filepath.Join(dirA, "PodA-2024-01-02-Ep-aaa111.mp3"), []byte("a"), 0666); err != nil {
		t.Fatalf("write A: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dirB, "PodB-2024-01-02-Ep-bbb222.mp3"), []byte("b"), 0666); err != nil {
		t.Fatalf("write B: %v", err)
	}

	hashSet, filenamesSet, _, _, _ := scanLocalPodFiles([]string{dirA, dirB})
	if hashSet.Cardinality() != 2 {
		t.Fatalf("got %d hashes, want 2", hashSet.Cardinality())
	}
	if !hashSet.Contains("aaa111") || !hashSet.Contains("bbb222") {
		t.Fatalf("expected both hashes present, got %v", hashSet)
	}
	if filenamesSet.Cardinality() != 2 {
		t.Fatalf("got %d filenames, want 2", filenamesSet.Cardinality())
	}
}

func TestBuildScanPaths(t *testing.T) {
	cases := []struct {
		name        string
		podcastsDir string
		archivesEnv string
		want        []string
	}{
		{"empty env returns just primary", "/p", "", []string{"/p"}},
		{"single extra path", "/p", "/a", []string{"/p", "/a"}},
		{"multiple paths", "/p", "/a:/b:/c", []string{"/p", "/a", "/b", "/c"}},
		{"dedupe primary", "/p", "/p:/a", []string{"/p", "/a"}},
		{"dedupe extras", "/p", "/a:/a:/b", []string{"/p", "/a", "/b"}},
		{"empty entries skipped", "/p", ":/a::", []string{"/p", "/a"}},
		{"whitespace trimmed", "/p", " /a : /b ", []string{"/p", "/a", "/b"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := buildScanPaths(tc.podcastsDir, tc.archivesEnv)
			if len(got) != len(tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("idx %d: got %q, want %q", i, got[i], tc.want[i])
				}
			}
		})
	}
}

func TestArchivedEpisodesExcludedFromDownloadList(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	podcastTitle := "Archive Test Show"
	archivedEpTitle := "Archived Episode"
	freshEpTitle := "Fresh Episode"

	archivedHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+archivedEpTitle)))
	freshHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+freshEpTitle)))
	archivedURL := "https://example.com/archived.mp3"
	freshURL := "https://example.com/fresh.mp3"
	archivedURLHash := fmt.Sprintf("%x", md5.Sum([]byte(archivedURL)))
	freshURLHash := fmt.Sprintf("%x", md5.Sum([]byte(freshURL)))

	if _, err := db.Exec(`
		INSERT INTO episodes (
			title, published, first_seen, last_seen, podcast_title,
			podcastname_episodename_hash, file_url_hash, file
		) VALUES
			(?, ?, ?, ?, ?, ?, ?, ?),
			(?, ?, ?, ?, ?, ?, ?, ?)
		;`,
		archivedEpTitle, "2020-01-01T00:00:00Z", ts, ts, podcastTitle, archivedHash, archivedURLHash, archivedURL,
		freshEpTitle, "2024-01-02T00:00:00Z", ts, ts, podcastTitle, freshHash, freshURLHash, freshURL,
	); err != nil {
		t.Fatalf("insert episodes: %v", err)
	}

	if _, err := db.Exec(`
		INSERT INTO archived_episodes (podcastname_episodename_hash, archived_path, archived_at)
		VALUES (?, ?, ?)
		;`, archivedHash, "/some/archive/path/archived.mp3", ts); err != nil {
		t.Fatalf("insert archived row: %v", err)
	}

	// Neither episode has a local file in tmpDir.
	generateDownloadList(tmpDir, []string{tmpDir})

	scriptText, err := os.ReadFile(filepath.Join(tmpDir, "download_pods.sh"))
	if err != nil {
		t.Fatalf("read script: %v", err)
	}
	text := string(scriptText)
	if !strings.Contains(text, freshURL) {
		t.Fatalf("expected fresh URL %q in download script, got %q", freshURL, text)
	}
	if strings.Contains(text, archivedURL) {
		t.Fatalf("expected archived URL %q to be EXCLUDED from download script, got %q", archivedURL, text)
	}
}

func TestRegisterAndUnregisterArchiveDir(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	archiveDir := t.TempDir()
	for _, name := range []string{
		"PodA-2020-01-02-Ep_One-aaa111.mp3",
		"PodA-2020-02-03-Ep_Two-bbb222.mp3",
		"not-a-podcast.txt",
		"._PodA-2020-03-04-Hidden-ccc333.mp3",
	} {
		if err := os.WriteFile(filepath.Join(archiveDir, name), []byte("x"), 0666); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	n, err := registerArchiveDir(archiveDir)
	if err != nil {
		t.Fatalf("registerArchiveDir: %v", err)
	}
	if n != 2 {
		t.Fatalf("registered %d, want 2", n)
	}

	hashes := fetchArchivedHashes()
	if !hashes.Contains("aaa111") || !hashes.Contains("bbb222") {
		t.Fatalf("expected both hashes registered, got %v", hashes)
	}
	if hashes.Cardinality() != 2 {
		t.Fatalf("got %d archived hashes, want 2", hashes.Cardinality())
	}

	// Re-running register on the same dir should refresh, not duplicate.
	n, err = registerArchiveDir(archiveDir)
	if err != nil {
		t.Fatalf("second registerArchiveDir: %v", err)
	}
	if n != 2 {
		t.Fatalf("re-registered %d, want 2", n)
	}
	if fetchArchivedHashes().Cardinality() != 2 {
		t.Fatalf("expected still 2 archived hashes after re-register")
	}

	// Unregister.
	n, err = unregisterArchiveDir(archiveDir)
	if err != nil {
		t.Fatalf("unregisterArchiveDir: %v", err)
	}
	if n != 2 {
		t.Fatalf("unregistered %d, want 2", n)
	}
	if fetchArchivedHashes().Cardinality() != 0 {
		t.Fatalf("expected 0 archived hashes after unregister")
	}
}

func TestReconcileArchiveRegistry(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	archiveDir := t.TempDir()
	stillThere := "PodA-2020-01-02-Still_There-aaa111.mp3"
	if err := os.WriteFile(filepath.Join(archiveDir, stillThere), []byte("x"), 0666); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if _, err := registerArchiveDir(archiveDir); err != nil {
		t.Fatalf("register: %v", err)
	}

	// Inject a registry row pointing at a path that doesn't exist.
	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	missingPath := filepath.Join(archiveDir, "definitely-not-here.mp3")
	if _, err := db.Exec(`
		INSERT INTO archived_episodes (podcastname_episodename_hash, archived_path, archived_at)
		VALUES (?, ?, ?)
		;`, "ghost123", missingPath, ts); err != nil {
		t.Fatalf("insert ghost: %v", err)
	}

	removed, err := reconcileArchiveRegistry()
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if removed != 1 {
		t.Fatalf("removed %d, want 1", removed)
	}
	hashes := fetchArchivedHashes()
	if hashes.Contains("ghost123") {
		t.Fatalf("ghost row should have been removed")
	}
	if !hashes.Contains("aaa111") {
		t.Fatalf("present-on-disk row should have been kept")
	}
}

func TestCheckErrPanicsOnNonHttpError(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected checkErr to panic on non-HTTP error")
		}
	}()
	checkErr(fmt.Errorf("test database error"))
}

func TestCheckErrNilIsNoop(t *testing.T) {
	// Should not panic
	checkErr(nil)
}

func TestCheckErrHttpErrorDoesNotPanic(t *testing.T) {
	// HTTP errors should be logged but not cause a panic
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("checkErr should not panic on HTTP error, got: %v", r)
		}
	}()
	checkErr(fmt.Errorf("http error: 404 Not Found"))
}

func TestNameMinusHash(t *testing.T) {
	cases := []struct {
		in     string
		want   string
		wantOk bool
	}{
		{"My_Podcast-2024-01-02-Episode_Title-abc123def.mp3", "My_Podcast-2024-01-02-Episode_Title", true},
		{"A-2020-01-01-B-ffff.mp3", "A-2020-01-01-B", true},
		{"no_extension-abc123", "", false},
		{"nodash.mp3", "", false},
	}
	for _, c := range cases {
		got, ok := nameMinusHash(c.in)
		if ok != c.wantOk || got != c.want {
			t.Fatalf("nameMinusHash(%q) = %q, %v; want %q, %v", c.in, got, ok, c.want, c.wantOk)
		}
	}
}

// An episode whose only surviving copy is named with the hash of a URL the
// feed has since rotated away from (so episodes.file_url_hash no longer
// matches the filename hash) must still be excluded from the download list.
// This is the 2026-07-05 incident scenario.
func TestRotatedURLHashTwinOnDiskExcludedFromDownloadList(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	podcastTitle := "Rotating Show"
	twinTitle := "Stale URL Episode"
	freshTitle := "Genuinely New Episode"

	twinEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+twinTitle)))
	freshEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+freshTitle)))
	currentURL := "https://example.com/current-token.mp3"
	currentURLHash := fmt.Sprintf("%x", md5.Sum([]byte(currentURL)))
	freshURL := "https://example.com/fresh.mp3"
	freshURLHash := fmt.Sprintf("%x", md5.Sum([]byte(freshURL)))

	// On disk the twin is named with the hash of a URL from years ago, which
	// matches neither the episode hash nor the current file_url_hash.
	staleURLHash := fmt.Sprintf("%x", md5.Sum([]byte("https://example.com/token-from-2019.mp3")))
	twinFilename := buildEpisodeFilenameWithHash(podcastTitle, twinTitle, "2019-06-01", staleURLHash)
	if err := os.WriteFile(filepath.Join(tmpDir, twinFilename), []byte("existing"), 0666); err != nil {
		t.Fatalf("write twin file: %v", err)
	}

	// A new-scheme file so the all-or-nothing transformed-title fallback stays out of the way.
	otherTitle := "Other Episode"
	otherEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+otherTitle)))
	otherFilename := buildEpisodeFilenameWithHash(podcastTitle, otherTitle, "2023-01-01", otherEpisodeHash)
	if err := os.WriteFile(filepath.Join(tmpDir, otherFilename), []byte("existing"), 0666); err != nil {
		t.Fatalf("write other file: %v", err)
	}

	_, err = db.Exec(`
		INSERT INTO episodes (
			title, published, first_seen, last_seen, podcast_title,
			podcastname_episodename_hash, file_url_hash, file
		) VALUES
			(?, ?, ?, ?, ?, ?, ?, ?),
			(?, ?, ?, ?, ?, ?, ?, ?)
		;`,
		twinTitle, "2019-06-01T00:00:00Z", ts, ts, podcastTitle, twinEpisodeHash, currentURLHash, currentURL,
		freshTitle, "2024-01-02T00:00:00Z", ts, ts, podcastTitle, freshEpisodeHash, freshURLHash, freshURL,
	)
	if err != nil {
		t.Fatalf("insert episodes: %v", err)
	}

	generateDownloadList(tmpDir, []string{tmpDir})

	script, err := os.ReadFile(filepath.Join(tmpDir, "download_pods.sh"))
	if err != nil {
		t.Fatalf("read download script: %v", err)
	}
	text := string(script)
	if !strings.Contains(text, freshURL) {
		t.Fatalf("expected fresh URL %q in download script, got %q", freshURL, text)
	}
	if strings.Contains(text, currentURL) {
		t.Fatalf("expected rotated-URL twin %q to be EXCLUDED from download script, got %q", currentURL, text)
	}
}

// Same scenario, but the twin's only trace is an archived_episodes row whose
// archived_path basename carries the stale hash — the file itself is on an
// unmounted volume and no scan path can see it.
func TestRotatedURLHashTwinInRegistryExcludedFromDownloadList(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	podcastTitle := "Rotating Show"
	twinTitle := "Archived Stale URL Episode"

	twinEpisodeHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+twinTitle)))
	currentURL := "https://example.com/current-token-2.mp3"
	currentURLHash := fmt.Sprintf("%x", md5.Sum([]byte(currentURL)))

	staleURLHash := fmt.Sprintf("%x", md5.Sum([]byte("https://example.com/token-from-2020.mp3")))
	twinFilename := buildEpisodeFilenameWithHash(podcastTitle, twinTitle, "2020-03-01", staleURLHash)

	_, err = db.Exec(
		`INSERT INTO archived_episodes (podcastname_episodename_hash, archived_path, archived_at) VALUES (?, ?, ?);`,
		staleURLHash, "/unmounted/archive/"+twinFilename, ts,
	)
	if err != nil {
		t.Fatalf("insert archive row: %v", err)
	}

	_, err = db.Exec(`
		INSERT INTO episodes (
			title, published, first_seen, last_seen, podcast_title,
			podcastname_episodename_hash, file_url_hash, file
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		;`,
		twinTitle, "2020-03-01T00:00:00Z", ts, ts, podcastTitle, twinEpisodeHash, currentURLHash, currentURL,
	)
	if err != nil {
		t.Fatalf("insert episode: %v", err)
	}

	generateDownloadList(tmpDir, []string{tmpDir})

	script, err := os.ReadFile(filepath.Join(tmpDir, "download_pods.sh"))
	if err == nil && strings.Contains(string(script), currentURL) {
		t.Fatalf("expected registry twin %q to be EXCLUDED from download script, got %q", currentURL, string(script))
	}
}

// Two distinct episodes published the SAME day whose titles differ only in
// digits ("Part 1"/"Part 2") collapse to one name-minus-hash prefix, because
// titleTransformation strips digits. The twin backstop must NOT treat Part 2's
// file as a copy of Part 1: an ambiguous prefix (owned by more than one
// episode in the db) never suppresses a download. This is the real
// "The Deobandis" pair the 2026-07-04 dedup run conflated.
func TestSameDayDigitCollidingEpisodesStillDownloaded(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	podcastTitle := "Analysis Show"
	part1Title := "The Deobandis: Part 1"
	part2Title := "The Deobandis: Part 2"

	part1Hash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+part1Title)))
	part2Hash := fmt.Sprintf("%x", md5.Sum([]byte(podcastTitle+part2Title)))
	part1URL := "https://example.com/deobandis-1.mp3"
	part2URL := "https://example.com/deobandis-2.mp3"
	part1URLHash := fmt.Sprintf("%x", md5.Sum([]byte(part1URL)))
	part2URLHash := fmt.Sprintf("%x", md5.Sum([]byte(part2URL)))

	// Part 2 is on disk under its canonical episode-hash name; Part 1 is not.
	part2Filename := buildEpisodeFilenameWithHash(podcastTitle, part2Title, "2016-04-14", part2Hash)
	if err := os.WriteFile(filepath.Join(tmpDir, part2Filename), []byte("existing"), 0666); err != nil {
		t.Fatalf("write part2 file: %v", err)
	}

	// Sanity: the two canonical filenames must actually share a prefix,
	// otherwise this test isn't exercising the ambiguity guard.
	part1Filename := buildEpisodeFilenameWithHash(podcastTitle, part1Title, "2016-04-14", part1Hash)
	nmh1, ok1 := nameMinusHash(part1Filename)
	nmh2, ok2 := nameMinusHash(part2Filename)
	if !ok1 || !ok2 || nmh1 != nmh2 {
		t.Fatalf("expected colliding prefixes, got %q vs %q", nmh1, nmh2)
	}

	_, err = db.Exec(`
		INSERT INTO episodes (
			title, published, first_seen, last_seen, podcast_title,
			podcastname_episodename_hash, file_url_hash, file
		) VALUES
			(?, ?, ?, ?, ?, ?, ?, ?),
			(?, ?, ?, ?, ?, ?, ?, ?)
		;`,
		part1Title, "2016-04-14T10:08:00Z", ts, ts, podcastTitle, part1Hash, part1URLHash, part1URL,
		part2Title, "2016-04-14T10:22:00Z", ts, ts, podcastTitle, part2Hash, part2URLHash, part2URL,
	)
	if err != nil {
		t.Fatalf("insert episodes: %v", err)
	}

	generateDownloadList(tmpDir, []string{tmpDir})

	script, err := os.ReadFile(filepath.Join(tmpDir, "download_pods.sh"))
	if err != nil {
		t.Fatalf("read download script: %v", err)
	}
	text := string(script)
	if !strings.Contains(text, part1URL) {
		t.Fatalf("expected Part 1 URL %q in download script despite prefix collision, got %q", part1URL, text)
	}
	if strings.Contains(text, part2URL) {
		t.Fatalf("expected Part 2 (present on disk) to be excluded, got %q", text)
	}
}

// TestReadConfigIgnoresComments checks that lines starting with # are
// treated as comments even when they contain a URL
func TestReadConfigIgnoresComments(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "gopodder.conf")
	content := "https://example.com/a.rss\n" +
		"# https://example.com/commented.rss\n" +
		"   # indented comment https://example.com/x.rss\n" +
		"https://example.com/b.rss\n"
	if err := os.WriteFile(p, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	urls, err := readConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"https://example.com/a.rss", "https://example.com/b.rss"}
	if len(urls) != len(want) || urls[0] != want[0] || urls[1] != want[1] {
		t.Fatalf("got %#v, want %#v", urls, want)
	}
}

// TestAnnotateConfLines checks comment insertion, that existing comments are
// preserved untouched, and that URLs without a title are left alone
func TestAnnotateConfLines(t *testing.T) {
	lines := []string{
		"https://example.com/a.rss", // no comment above: insert
		"# my note about B",         // unrelated comment: keep, insert below
		"https://example.com/b.rss", //
		"# Podcast C",               // already annotated: no duplicate
		"https://example.com/c.rss", //
		"",                          //
		"https://example.com/d.rss", // no title known: leave alone
		"",                          //
	}
	titles := map[string]string{
		"https://example.com/a.rss": "Podcast A",
		"https://example.com/b.rss": "Podcast B",
		"https://example.com/c.rss": "Podcast C",
	}

	got := annotateConfLines(lines, titles)
	want := []string{
		"# Podcast A",
		"https://example.com/a.rss",
		"# my note about B",
		"# Podcast B",
		"https://example.com/b.rss",
		"# Podcast C",
		"https://example.com/c.rss",
		"",
		"https://example.com/d.rss",
		"",
	}
	if len(got) != len(want) {
		t.Fatalf("got %d lines %#v, want %d lines %#v", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d: got %q, want %q", i, got[i], want[i])
		}
	}

	// Running again with the same titles must be a no-op (idempotent)
	again := annotateConfLines(got, titles)
	if strings.Join(again, "\n") != strings.Join(got, "\n") {
		t.Fatalf("not idempotent: got %#v", again)
	}
}

func TestTitleTransformationNonLatinAndDigits(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"日本が米国債について教えてくれること", "Untitled"},
		{"2026", "Untitled"},
		{"123-456", "Untitled"},
		{"", "Untitled"},
		{"!!!", "Untitled"},
		{"ASIA LEADS THE US", "Asia_Leads_The_Us"},
		{"Episode 42", "Episode"},
	}
	for _, tc := range cases {
		if got := titleTransformation(tc.in); got != tc.want {
			t.Errorf("titleTransformation(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestSeeWhatPodsWeAlreadyHaveNonLatinNoPanic(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := openDB(dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	for _, epTitle := range []string{"日本が米国債について教えてくれること", "2026"} {
		h := md5Hex("Capital Flows" + epTitle)
		u := "https://example.com/" + h + ".mp3"
		_, err := db.Exec(`
			INSERT INTO episodes (
				podcast_title, title, published, first_seen, last_seen,
				podcastname_episodename_hash, file_url_hash, file
			) VALUES ('Capital Flows', ?, '2026-08-26T00:00:00Z', ?, ?, ?, ?, ?);`,
			epTitle, ts, ts, h, md5Hex(u), u)
		if err != nil {
			t.Fatalf("insert %s: %v", epTitle, err)
		}
	}

	got := seeWhatPodsWeAlreadyHave(dbFileName, []string{tmpDir})
	if got.Cardinality() != 2 {
		t.Fatalf("expected 2 pending episodes, got %d", got.Cardinality())
	}
}

func TestNormalizeAlbumTag(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"Capital Flows and Asset Markets (private feed for mike@example.com)", "Capital Flows and Asset Markets"},
		{"Angela Nagle's Newsletter (private feed for user@example.com)", "Angela Nagle's Newsletter"},
		{"Hidden Forces Premium (🔓 for Michael Wharton)", "Hidden Forces Premium"},
		{"Some Show (PRIVATE FEED FOR someone)", "Some Show"},
		{"Capital Flows and Asset Markets", "Capital Flows and Asset Markets"},
		{"Bungacast (Patreon feed)", "Bungacast (Patreon feed)"},
		{"Complex Systems with Patrick McKenzie (patio11)", "Complex Systems with Patrick McKenzie (patio11)"},
		{"Machine Learning Street Talk (MLST)", "Machine Learning Street Talk (MLST)"},
	}
	for _, tc := range cases {
		if got := normalizeAlbumTag(tc.in); got != tc.want {
			t.Errorf("normalizeAlbumTag(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestTagSinglePodNormalizesPrivateFeedAlbum(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name      string
		albumIn   string
		albumWant string
	}{
		{
			name:      "substack private feed",
			albumIn:   "Capital Flows and Asset Markets (private feed for mike@example.com)",
			albumWant: "Capital Flows and Asset Markets",
		},
		{
			name:      "unlock emoji private feed",
			albumIn:   "Hidden Forces Premium (🔓 for Michael Wharton)",
			albumWant: "Hidden Forces Premium",
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, fmt.Sprintf("ep-%d.mp3", i))
			if err := os.WriteFile(p, fakeMP3Payload(8192), 0666); err != nil {
				t.Fatal(err)
			}
			if err := tagSinglePod(p, "Test Episode Title", tc.albumIn, "", ""); err != nil {
				t.Fatalf("tagSinglePod: %v", err)
			}
			tag, err := id3v2.Open(p, id3v2.Options{Parse: true})
			if err != nil {
				t.Fatalf("id3v2.Open: %v", err)
			}
			defer tag.Close()
			if tag.Album() != tc.albumWant {
				t.Fatalf("tag.Album() = %q, want %q", tag.Album(), tc.albumWant)
			}
			if tag.Title() != "Test Episode Title" {
				t.Fatalf("tag.Title() = %q, want %q", tag.Title(), "Test Episode Title")
			}
		})
	}
}
