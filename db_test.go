package main

import (
	"crypto/md5"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNullPodcastTitleCleanup(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}

	// Insert rows with NULL and empty podcast_title into episodes
	_, err = db.Exec(`INSERT INTO episodes (podcast_title, title, first_seen, last_seen, podcastname_episodename_hash) VALUES (NULL, 'Ep Null', ?, ?, 'hash-null')`, ts, ts)
	if err != nil {
		t.Fatalf("insert NULL row: %v", err)
	}
	_, err = db.Exec(`INSERT INTO episodes (podcast_title, title, first_seen, last_seen, podcastname_episodename_hash) VALUES ('', 'Ep Empty', ?, ?, 'hash-empty')`, ts, ts)
	if err != nil {
		t.Fatalf("insert empty row: %v", err)
	}
	_, err = db.Exec(`INSERT INTO episodes (podcast_title, title, first_seen, last_seen, podcastname_episodename_hash) VALUES ('  ', 'Ep Spaces', ?, ?, 'hash-spaces')`, ts, ts)
	if err != nil {
		t.Fatalf("insert whitespace-only row: %v", err)
	}

	// Insert a valid row that should survive cleanup
	_, err = db.Exec(`INSERT INTO episodes (podcast_title, title, first_seen, last_seen, podcastname_episodename_hash) VALUES ('Good Podcast', 'Ep Good', ?, ?, 'hash-good')`, ts, ts)
	if err != nil {
		t.Fatalf("insert good row: %v", err)
	}

	// Same for interactive_episodes (podcast_title is NOT NULL so we can only test empty/spaces)
	_, err = db.Exec(`INSERT INTO interactive_episodes (podcast_title, title, first_seen, last_seen, podcastname_episodename_hash) VALUES ('', 'IE Empty', ?, ?, 'ie-hash-empty')`, ts, ts)
	if err != nil {
		t.Fatalf("insert interactive empty row: %v", err)
	}
	_, err = db.Exec(`INSERT INTO interactive_episodes (podcast_title, title, first_seen, last_seen, podcastname_episodename_hash) VALUES ('  ', 'IE Spaces', ?, ?, 'ie-hash-spaces')`, ts, ts)
	if err != nil {
		t.Fatalf("insert interactive spaces row: %v", err)
	}
	_, err = db.Exec(`INSERT INTO interactive_episodes (podcast_title, title, first_seen, last_seen, podcastname_episodename_hash) VALUES ('Good Interactive', 'IE Good', ?, ?, 'ie-hash-good')`, ts, ts)
	if err != nil {
		t.Fatalf("insert interactive good row: %v", err)
	}

	db.Close()

	// Run createTablesIfNotExist again — this triggers the cleanup migration
	createTablesIfNotExist()

	// Verify bad rows are gone, good rows remain
	db, err = sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer db.Close()

	var count int
	err = db.QueryRow(`SELECT COUNT(*) FROM episodes`).Scan(&count)
	if err != nil {
		t.Fatalf("count episodes: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 episode row after cleanup, got %d", count)
	}

	var survivingTitle string
	err = db.QueryRow(`SELECT podcast_title FROM episodes`).Scan(&survivingTitle)
	if err != nil {
		t.Fatalf("query surviving episode: %v", err)
	}
	if survivingTitle != "Good Podcast" {
		t.Fatalf("expected surviving title %q, got %q", "Good Podcast", survivingTitle)
	}

	err = db.QueryRow(`SELECT COUNT(*) FROM interactive_episodes`).Scan(&count)
	if err != nil {
		t.Fatalf("count interactive_episodes: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 interactive_episodes row after cleanup, got %d", count)
	}

	err = db.QueryRow(`SELECT podcast_title FROM interactive_episodes`).Scan(&survivingTitle)
	if err != nil {
		t.Fatalf("query surviving interactive episode: %v", err)
	}
	if survivingTitle != "Good Interactive" {
		t.Fatalf("expected surviving title %q, got %q", "Good Interactive", survivingTitle)
	}
}

func TestUpdateDatabaseForDownloadsNormalizesExistingHash(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	podcastTitle := "Repair Show"
	episodeTitle := "Repair Episode"
	filename := buildEpisodeFilename(podcastTitle, episodeTitle, "2024-01-02")
	fullPath := filepath.Join(tmpDir, filename)
	if err := os.WriteFile(fullPath, []byte("mp3"), 0666); err != nil {
		t.Fatalf("write podcast file: %v", err)
	}

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	oldHash := fmt.Sprintf("%x", md5.Sum([]byte("https://example.com/audio.mp3")))
	_, err = db.Exec(`
		INSERT INTO downloads (filename, hash, first_seen, last_seen, tagged_at)
		VALUES (?, ?, ?, ?, NULL)
		;`,
		filename, oldHash, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z",
	)
	if err != nil {
		t.Fatalf("insert downloads row: %v", err)
	}

	updateDatabaseForDownloads()

	wantHash, _, err := hashFromFilename(filename)
	if err != nil {
		t.Fatalf("hashFromFilename: %v", err)
	}

	var gotHash string
	if err := db.QueryRow(`SELECT hash FROM downloads WHERE filename = ?;`, filename).Scan(&gotHash); err != nil {
		t.Fatalf("query downloads row: %v", err)
	}
	if gotHash != wantHash {
		t.Fatalf("got hash %q, want %q", gotHash, wantHash)
	}
}

// renameTestFeed builds the pod map and episode list for a feed titled
// podTitle whose episodes carry stable guids — the shape of a feed before and
// after a publisher renames the show.
func renameTestFeed(podTitle string, n int) (map[string]string, []M) {
	pod := map[string]string{"title": podTitle, "author": "a", "category": "c",
		"description": "d", "language": "l", "link": "https://example.com/" + podTitle}
	episodes := make([]M, 0, n)
	for i := 0; i < n; i++ {
		episodes = append(episodes, M{
			"title":     fmt.Sprintf("Episode number %d with a distinctive name", i),
			"guid":      fmt.Sprintf("urn:test:guid-%d", i),
			"published": fmt.Sprintf("2026-06-%02dT10:00:00Z", i+1),
			"file":      fmt.Sprintf("https://example.com/audio/%d.mp3", i),
		})
	}
	return pod, episodes
}

// A feed whose title is unknown but whose guids overwhelmingly belong to an
// existing podcast is that podcast renamed (the 2026-07-09 "Arts & Ideas" →
// "Free Thinking" incident). The rename must happen in place: one podcasts
// row, podcast_title rewritten, and — critically — episode hashes untouched,
// because the hash is what ties a row to its file on disk.
func TestPodcastRenameUpdatesInPlace(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	oldPod, episodes := renameTestFeed("Arts & Ideas", 5)
	podEpisodesIntoDatabase(db, oldPod, episodes)

	newPod, episodes := renameTestFeed("Free Thinking", 5)
	// One genuinely new episode alongside the renamed back catalogue
	episodes = append(episodes, M{"title": "A brand new episode about rocks",
		"guid": "urn:test:guid-new", "published": "2026-07-09T10:00:00Z",
		"file": "https://example.com/audio/new.mp3"})
	podEpisodesIntoDatabase(db, newPod, episodes)

	var podCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM podcasts;`).Scan(&podCount); err != nil {
		t.Fatalf("count podcasts: %v", err)
	}
	if podCount != 1 {
		t.Fatalf("expected 1 podcasts row after rename, got %d", podCount)
	}
	var podTitle string
	if err := db.QueryRow(`SELECT title FROM podcasts;`).Scan(&podTitle); err != nil {
		t.Fatalf("query podcast title: %v", err)
	}
	if podTitle != "Free Thinking" {
		t.Fatalf("podcasts row title = %q, want Free Thinking", podTitle)
	}

	var epCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM episodes;`).Scan(&epCount); err != nil {
		t.Fatalf("count episodes: %v", err)
	}
	if epCount != 6 {
		t.Fatalf("expected 6 episode rows (5 renamed + 1 new), got %d", epCount)
	}

	// The back catalogue keeps its old-title hashes under the new name
	for i := 0; i < 5; i++ {
		epTitle := fmt.Sprintf("Episode number %d with a distinctive name", i)
		oldHash := fmt.Sprintf("%x", md5.Sum([]byte("Arts & Ideas"+epTitle)))
		var gotPod string
		if err := db.QueryRow(`SELECT podcast_title FROM episodes WHERE podcastname_episodename_hash=?;`, oldHash).Scan(&gotPod); err != nil {
			t.Fatalf("episode %d lost its original hash %s: %v", i, oldHash, err)
		}
		if gotPod != "Free Thinking" {
			t.Fatalf("episode %d podcast_title = %q, want Free Thinking", i, gotPod)
		}
	}

	// The genuinely new episode hashes under the new podcast name
	newHash := fmt.Sprintf("%x", md5.Sum([]byte("Free Thinking"+"A brand new episode about rocks")))
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM episodes WHERE podcastname_episodename_hash=?;`, newHash).Scan(&n); err != nil || n != 1 {
		t.Fatalf("new episode not inserted under new-name hash: n=%d err=%v", n, err)
	}
}

// A new feed that happens to share a couple of guids with an existing podcast
// is NOT a rename — below the match threshold it must be added as a new
// podcast, exactly as before.
func TestPodcastRenameNotDetectedBelowThreshold(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	oldPod, oldEpisodes := renameTestFeed("Some Established Show", 6)
	podEpisodesIntoDatabase(db, oldPod, oldEpisodes)

	newPod, newEpisodes := renameTestFeed("A Different Show Entirely", 6)
	// Overlap on 2 of 6 guids: under renameMinGuidMatches and under half
	for i := 2; i < 6; i++ {
		newEpisodes[i]["guid"] = fmt.Sprintf("urn:test:other-%d", i)
	}
	podEpisodesIntoDatabase(db, newPod, newEpisodes)

	var podCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM podcasts;`).Scan(&podCount); err != nil {
		t.Fatalf("count podcasts: %v", err)
	}
	if podCount != 2 {
		t.Fatalf("expected 2 podcasts rows (no rename), got %d", podCount)
	}
}

// A retitled episode (same guid, same published date, new title) must refresh
// the existing row instead of inserting a twin that would be re-downloaded.
func TestEpisodeRetitleRefreshedByGuidNoTwinRow(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	pod, episodes := renameTestFeed("The Knowledge Project", 4)
	podEpisodesIntoDatabase(db, pod, episodes)

	// Feed retitles episode 0, keeping guid and published date
	episodes[0]["title"] = "A completely rewritten marketing title"
	podEpisodesIntoDatabase(db, pod, episodes)

	var epCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM episodes;`).Scan(&epCount); err != nil {
		t.Fatalf("count episodes: %v", err)
	}
	if epCount != 4 {
		t.Fatalf("expected 4 episode rows (retitle refreshed in place), got %d", epCount)
	}
	origHash := fmt.Sprintf("%x", md5.Sum([]byte("The Knowledge Project"+"Episode number 0 with a distinctive name")))
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM episodes WHERE podcastname_episodename_hash=?;`, origHash).Scan(&n); err != nil || n != 1 {
		t.Fatalf("retitled episode lost its original row: n=%d err=%v", n, err)
	}
}

// Two same-day episodes of a feed that reuses one junk guid must both be
// inserted when their titles don't corroborate a retitle... unless the date
// corroborates. Same date + same guid IS treated as a retitle (matching the
// trust skip.go already places in same-podcast guids), so distinct episodes
// sharing a guid must differ in published date to both get rows.
func TestEpisodeGuidFallbackDistinctEpisodesDifferentDates(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	pod := map[string]string{"title": "Junk Guid Daily", "author": "a", "category": "c",
		"description": "d", "language": "l", "link": "k"}
	episodes := []M{
		{"title": "Markets slide on tariff news", "guid": "1",
			"published": "2026-07-01T06:00:00Z", "file": "https://x/1.mp3"},
	}
	podEpisodesIntoDatabase(db, pod, episodes)

	episodes = []M{
		{"title": "An interview about gardening", "guid": "1",
			"published": "2026-07-02T06:00:00Z", "file": "https://x/2.mp3"},
	}
	podEpisodesIntoDatabase(db, pod, episodes)

	var epCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM episodes;`).Scan(&epCount); err != nil {
		t.Fatalf("count episodes: %v", err)
	}
	if epCount != 2 {
		t.Fatalf("expected 2 episode rows for distinct junk-guid episodes, got %d", epCount)
	}
}

// A repeat re-entering the feed with a fresh guid AND a new published date
// (the re-broadcast) must collapse into the existing row by exact title —
// the identity the episode hash provided before podcast renames split it.
func TestEpisodeRepeatNewGuidNewDateRefreshedByTitle(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	pod := map[string]string{"title": "Free Thinking", "author": "a", "category": "c",
		"description": "d", "language": "l", "link": "k"}
	episodes := []M{{"title": "Hitchhiking", "guid": "urn:bbc:podcast:p0bpr86s",
		"published": "2023-06-15T16:00:00Z", "file": "https://x/orig.mp3"}}
	podEpisodesIntoDatabase(db, pod, episodes)

	// Same episode repeated: new guid, new date, identical title
	episodes = []M{{"title": "Hitchhiking", "guid": "urn:bbc:podcast:p0hffcg6",
		"published": "2024-02-28T17:00:00Z", "file": "https://x/repeat.mp3"}}
	podEpisodesIntoDatabase(db, pod, episodes)

	var epCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM episodes;`).Scan(&epCount); err != nil {
		t.Fatalf("count episodes: %v", err)
	}
	if epCount != 1 {
		t.Fatalf("expected repeat to refresh the existing row, got %d rows", epCount)
	}
	origHash := fmt.Sprintf("%x", md5.Sum([]byte("Free Thinking"+"Hitchhiking")))
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM episodes WHERE podcastname_episodename_hash=?;`, origHash).Scan(&n); err != nil || n != 1 {
		t.Fatalf("repeat did not keep the original row identity: n=%d err=%v", n, err)
	}
}

// Feed URLs are recorded on the podcasts row, kept when a re-parse carries no
// URL, preserved through a rename, and queryable via podcastTitlesByURL
func TestPodcastFeedURLRecorded(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	pod, episodes := renameTestFeed("Arts & Ideas", 5)
	pod[feedURL] = "https://example.com/feed.rss"
	podEpisodesIntoDatabase(db, pod, episodes)

	var gotURL string
	if err := db.QueryRow(`SELECT url FROM podcasts WHERE title = 'Arts & Ideas';`).Scan(&gotURL); err != nil {
		t.Fatalf("query url: %v", err)
	}
	if gotURL != "https://example.com/feed.rss" {
		t.Fatalf("url = %q, want the feed URL", gotURL)
	}

	// A re-parse without a feed URL must not clobber the recorded one
	pod2, episodes := renameTestFeed("Arts & Ideas", 5)
	podEpisodesIntoDatabase(db, pod2, episodes)
	if err := db.QueryRow(`SELECT url FROM podcasts WHERE title = 'Arts & Ideas';`).Scan(&gotURL); err != nil || gotURL != "https://example.com/feed.rss" {
		t.Fatalf("url after url-less re-parse = %q err=%v, want unchanged", gotURL, err)
	}

	// The URL survives a rename (same feed URL, new title)
	newPod, episodes := renameTestFeed("Free Thinking", 5)
	newPod[feedURL] = "https://example.com/feed.rss"
	podEpisodesIntoDatabase(db, newPod, episodes)
	if err := db.QueryRow(`SELECT url FROM podcasts WHERE title = 'Free Thinking';`).Scan(&gotURL); err != nil || gotURL != "https://example.com/feed.rss" {
		t.Fatalf("url after rename = %q err=%v, want unchanged", gotURL, err)
	}

	m := podcastTitlesByURL()
	if len(m) != 1 || m["https://example.com/feed.rss"] != "Free Thinking" {
		t.Fatalf("podcastTitlesByURL = %#v, want feed URL -> Free Thinking", m)
	}
}

// Dbs created before podcasts.url existed gain the column via the migration
// in createTablesIfNotExist, with existing rows intact
func TestPodcastsURLColumnMigration(t *testing.T) {
	useTempWorkingDir(t)

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	_, err = db.Exec(`
		CREATE TABLE podcasts (
			title TEXT PRIMARY KEY,
			author TEXT,
			description TEXT,
			language TEXT,
			link TEXT,
			category TEXT,
			first_seen TEXT NOT NULL,
			last_seen TEXT NOT NULL
		);`)
	if err != nil {
		t.Fatalf("create old-schema podcasts: %v", err)
	}
	_, err = db.Exec(`INSERT INTO podcasts (title, first_seen, last_seen) VALUES ('Old Pod', ?, ?);`, ts, ts)
	if err != nil {
		t.Fatalf("insert old row: %v", err)
	}
	db.Close()

	createTablesIfNotExist()

	db, err = sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer db.Close()

	var gotURL sql.NullString
	if err := db.QueryRow(`SELECT url FROM podcasts WHERE title = 'Old Pod';`).Scan(&gotURL); err != nil {
		t.Fatalf("url column missing after migration: %v", err)
	}
	if gotURL.Valid {
		t.Fatalf("expected NULL url on migrated row, got %q", gotURL.String)
	}
}

func TestEpisodeRefreshUpdatesFileAndLengthKeepsIdentity(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	pod := map[string]string{
		"title": "Capital Flows", "author": "a", "category": "c",
		"description": "d", "language": "l", "link": "https://example.com",
	}
	origURL := "https://example.com/preview.mp3?token=old"
	origURLHash := fmt.Sprintf("%x", md5.Sum([]byte(origURL)))
	epHash := fmt.Sprintf("%x", md5.Sum([]byte("Capital Flows"+"Macro Update")))

	podEpisodesIntoDatabase(db, pod, []M{{
		"title":         "Macro Update",
		"guid":          "substack:post:100",
		"published":     "2026-10-01T10:00:00Z",
		"updated":       "2026-10-01T10:00:00Z",
		"file":          origURL,
		"format":        "audio/mpeg",
		enclosureLength: "123456",
	}})

	// Second parse: URL, format, updated, and length change; guid changes too
	// (to verify guid is preserved on update).
	newURL := "https://example.com/full.mp3?token=new"
	podEpisodesIntoDatabase(db, pod, []M{{
		"title":         "Macro Update",
		"guid":          "substack:post:other",
		"published":     "2026-10-01T10:00:00Z",
		"updated":       "2026-12-19T12:00:00Z",
		"file":          newURL,
		"format":        "audio/mp4",
		enclosureLength: "9876543",
	}})

	var gotFile, gotFormat, gotUpdated, gotURLHash, gotGuid string
	var gotLen sql.NullInt64
	if err := db.QueryRow(`
		SELECT file, format, updated, file_url_hash, guid, enclosure_length
		FROM episodes WHERE podcastname_episodename_hash = ?;`, epHash).
		Scan(&gotFile, &gotFormat, &gotUpdated, &gotURLHash, &gotGuid, &gotLen); err != nil {
		t.Fatalf("query episode: %v", err)
	}
	if gotFile != newURL {
		t.Fatalf("file = %q, want %q", gotFile, newURL)
	}
	if gotFormat != "audio/mp4" {
		t.Fatalf("format = %q, want audio/mp4", gotFormat)
	}
	if gotUpdated != "2026-12-19T12:00:00Z" {
		t.Fatalf("updated = %q, want 2026-12-19T12:00:00Z", gotUpdated)
	}
	if !gotLen.Valid || gotLen.Int64 != 9876543 {
		t.Fatalf("enclosure_length = %+v, want 9876543", gotLen)
	}
	if gotURLHash != origURLHash {
		t.Fatalf("file_url_hash changed from %q to %q; must remain immutable", origURLHash, gotURLHash)
	}
	if gotGuid != "substack:post:100" {
		t.Fatalf("guid changed to %q; must remain immutable", gotGuid)
	}

	// Third parse: empty enclosure / zero or negative length must not clobber.
	podEpisodesIntoDatabase(db, pod, []M{{
		"title":         "Macro Update",
		"guid":          "substack:post:100",
		"published":     "2026-10-01T10:00:00Z",
		"updated":       "",
		"file":          "",
		"format":        "",
		enclosureLength: "0",
	}})
	if err := db.QueryRow(`
		SELECT file, format, updated, file_url_hash, enclosure_length
		FROM episodes WHERE podcastname_episodename_hash = ?;`, epHash).
		Scan(&gotFile, &gotFormat, &gotUpdated, &gotURLHash, &gotLen); err != nil {
		t.Fatalf("query episode after empty parse: %v", err)
	}
	if gotFile != newURL || gotFormat != "audio/mp4" || gotUpdated != "2026-12-19T12:00:00Z" ||
		!gotLen.Valid || gotLen.Int64 != 9876543 || gotURLHash != origURLHash {
		t.Fatalf("empty enclosure clobbered fields: file=%q format=%q updated=%q urlHash=%q len=%+v",
			gotFile, gotFormat, gotUpdated, gotURLHash, gotLen)
	}
}

func TestEpisodeEnclosureLengthPositiveOnly(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	pod := map[string]string{
		"title": "Length Show", "author": "a", "category": "c",
		"description": "d", "language": "l", "link": "https://example.com",
	}
	podEpisodesIntoDatabase(db, pod, []M{
		{"title": "Ep Zero", "guid": "g0", "published": "2026-01-01T00:00:00Z", "file": "https://x/0.mp3", enclosureLength: "0"},
		{"title": "Ep Neg", "guid": "g1", "published": "2026-01-02T00:00:00Z", "file": "https://x/1.mp3", enclosureLength: "-500"},
		{"title": "Ep Bad", "guid": "g2", "published": "2026-01-03T00:00:00Z", "file": "https://x/2.mp3", enclosureLength: "abc"},
		{"title": "Ep Empty", "guid": "g3", "published": "2026-01-04T00:00:00Z", "file": "https://x/3.mp3"},
		{"title": "Ep Pos", "guid": "g4", "published": "2026-01-05T00:00:00Z", "file": "https://x/4.mp3", enclosureLength: "55555"},
	})

	for _, epTitle := range []string{"Ep Zero", "Ep Neg", "Ep Bad", "Ep Empty"} {
		h := fmt.Sprintf("%x", md5.Sum([]byte("Length Show"+epTitle)))
		var got sql.NullInt64
		if err := db.QueryRow(`SELECT enclosure_length FROM episodes WHERE podcastname_episodename_hash = ?;`, h).Scan(&got); err != nil {
			t.Fatalf("query %s: %v", epTitle, err)
		}
		if got.Valid {
			t.Errorf("%s: got enclosure_length=%d, want NULL", epTitle, got.Int64)
		}
	}

	hPos := fmt.Sprintf("%x", md5.Sum([]byte("Length Show"+"Ep Pos")))
	var gotPos sql.NullInt64
	if err := db.QueryRow(`SELECT enclosure_length FROM episodes WHERE podcastname_episodename_hash = ?;`, hPos).Scan(&gotPos); err != nil {
		t.Fatalf("query Ep Pos: %v", err)
	}
	if !gotPos.Valid || gotPos.Int64 != 55555 {
		t.Fatalf("Ep Pos: got %+v, want 55555", gotPos)
	}
}

func TestEpisodeSiblingPathsRefreshFileAndLength(t *testing.T) {
	useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	// Guid-sibling path: retitled episode refreshes original row's file & length
	// while keeping file_url_hash and guid intact.
	pod := map[string]string{
		"title": "Show One", "author": "a", "category": "c",
		"description": "d", "language": "l", "link": "https://example.com",
	}
	origURL1 := "https://example.com/v1.mp3"
	origURLHash1 := fmt.Sprintf("%x", md5.Sum([]byte(origURL1)))
	origHash1 := fmt.Sprintf("%x", md5.Sum([]byte("Show One"+"Original Title")))

	podEpisodesIntoDatabase(db, pod, []M{{
		"title": "Original Title", "guid": "guid-1",
		"published": "2026-06-01T10:00:00Z", "file": origURL1, enclosureLength: "1000",
	}})

	newURL1 := "https://example.com/v2.mp3"
	podEpisodesIntoDatabase(db, pod, []M{{
		"title": "Retitled Marketing Title", "guid": "guid-1",
		"published": "2026-06-01T10:00:00Z", "file": newURL1, enclosureLength: "2000",
	}})

	var gotFile, gotURLHash, gotGuid string
	var gotLen sql.NullInt64
	if err := db.QueryRow(`SELECT file, file_url_hash, guid, enclosure_length FROM episodes WHERE podcastname_episodename_hash = ?;`, origHash1).
		Scan(&gotFile, &gotURLHash, &gotGuid, &gotLen); err != nil {
		t.Fatalf("query guid sibling: %v", err)
	}
	if gotFile != newURL1 || gotURLHash != origURLHash1 || gotGuid != "guid-1" || !gotLen.Valid || gotLen.Int64 != 2000 {
		t.Fatalf("guid sibling got file=%q urlHash=%q guid=%q len=%+v", gotFile, gotURLHash, gotGuid, gotLen)
	}

	// Title-sibling path: after a podcast rename (so md5(newPod+title) misses),
	// a repeat with a fresh guid and date matches by title and refreshes file & length.
	origURL2 := "https://example.com/repeat-v1.mp3"
	origURLHash2 := fmt.Sprintf("%x", md5.Sum([]byte(origURL2)))
	origHash2 := fmt.Sprintf("%x", md5.Sum([]byte("Old Show Name"+"Repeated Episode")))
	_, err = db.Exec(`INSERT INTO podcasts (title, first_seen, last_seen) VALUES ('New Show Name', ?, ?);`, ts, ts)
	if err != nil {
		t.Fatalf("insert renamed podcast: %v", err)
	}
	_, err = db.Exec(`
		INSERT INTO episodes (title, guid, published, first_seen, last_seen, podcast_title, podcastname_episodename_hash, file_url_hash, file, enclosure_length)
		VALUES ('Repeated Episode', 'old-guid', '2023-06-15T16:00:00Z', ?, ?, 'New Show Name', ?, ?, ?, 3000);`,
		ts, ts, origHash2, origURLHash2, origURL2)
	if err != nil {
		t.Fatalf("insert renamed episode: %v", err)
	}

	pod2 := map[string]string{
		"title": "New Show Name", "author": "a", "category": "c",
		"description": "d", "language": "l", "link": "https://example.com",
	}
	newURL2 := "https://example.com/repeat-v2.mp3"
	podEpisodesIntoDatabase(db, pod2, []M{{
		"title": "Repeated Episode", "guid": "fresh-guid",
		"published": "2026-06-15T16:00:00Z", "file": newURL2, enclosureLength: "4000",
	}})

	if err := db.QueryRow(`SELECT file, file_url_hash, guid, enclosure_length FROM episodes WHERE podcastname_episodename_hash = ?;`, origHash2).
		Scan(&gotFile, &gotURLHash, &gotGuid, &gotLen); err != nil {
		t.Fatalf("query title sibling: %v", err)
	}
	if gotFile != newURL2 || gotURLHash != origURLHash2 || gotGuid != "old-guid" || !gotLen.Valid || gotLen.Int64 != 4000 {
		t.Fatalf("title sibling got file=%q urlHash=%q guid=%q len=%+v", gotFile, gotURLHash, gotGuid, gotLen)
	}
}

func TestEpisodesEnclosureLengthColumnMigration(t *testing.T) {
	useTempWorkingDir(t)

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	_, err = db.Exec(`
		CREATE TABLE episodes (
			author TEXT, description TEXT, episode INTEGER,
			file TEXT, format TEXT, guid TEXT,
			link TEXT, published TEXT, title TEXT,
			updated TEXT, first_seen TEXT, last_seen TEXT,
			podcast_title TEXT, podcastname_episodename_hash TEXT PRIMARY KEY,
			file_url_hash TEXT
		);`)
	if err != nil {
		t.Fatalf("create old-schema episodes: %v", err)
	}
	_, err = db.Exec(`INSERT INTO episodes (podcast_title, title, first_seen, last_seen, podcastname_episodename_hash) VALUES ('Old Pod', 'Old Ep', ?, ?, 'h1');`, ts, ts)
	if err != nil {
		t.Fatalf("insert old row: %v", err)
	}
	db.Close()

	createTablesIfNotExist()

	db, err = sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer db.Close()

	var gotLen sql.NullInt64
	if err := db.QueryRow(`SELECT enclosure_length FROM episodes WHERE podcastname_episodename_hash = 'h1';`).Scan(&gotLen); err != nil {
		t.Fatalf("enclosure_length column missing after migration: %v", err)
	}
	if gotLen.Valid {
		t.Fatalf("expected NULL enclosure_length on migrated row, got %d", gotLen.Int64)
	}
}

func TestPodcastRenameWritesAlertToAlertsLog(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	db, err := openDB(dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	oldPod, episodes := renameTestFeed("Capital Flows and Asset Markets (private feed for mike@example.com)", 5)
	oldPod[feedURL] = "https://example.com/feed/podcast/1234/s3cr3t-t0ken.rss"
	podEpisodesIntoDatabase(db, oldPod, episodes)

	// No alert should exist before a rename happens.
	alertPath := filepath.Join(tmpDir, alertsFileName)
	if _, err := os.Stat(alertPath); !os.IsNotExist(err) {
		t.Fatalf("expected no %s before rename, stat err=%v", alertsFileName, err)
	}

	// Same feed URL now serves downgraded public title.
	newPod, episodes := renameTestFeed("Capital Flows and Asset Markets", 5)
	newPod[feedURL] = "https://example.com/feed/podcast/1234/s3cr3t-t0ken.rss"
	podEpisodesIntoDatabase(db, newPod, episodes)

	data, err := os.ReadFile(alertPath)
	if err != nil {
		t.Fatalf("expected %s to be written on rename: %v", alertsFileName, err)
	}
	text := string(data)
	for _, wantSub := range []string{
		"WARNING:",
		"Capital Flows and Asset Markets (private feed for mike@example.com)",
		"Capital Flows and Asset Markets",
		"5/5 feed guids matched",
	} {
		if !strings.Contains(text, wantSub) {
			t.Errorf("alerts.log missing %q; got:\n%s", wantSub, text)
		}
	}
	// Private feed URLs embed the subscriber's access token; the alert is
	// meant to be forwarded, so it must not carry the URL.
	for _, secret := range []string{"s3cr3t-t0ken", "example.com/feed"} {
		if strings.Contains(text, secret) {
			t.Errorf("alerts.log leaks the feed URL (%q); got:\n%s", secret, text)
		}
	}
}

func TestUpdateDatabaseForDownloadsBatchInsertsAndUpdates(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	existingFn := buildEpisodeFilename("Show", "Existing Episode", "2026-01-01")
	freshFn := buildEpisodeFilename("Show", "Fresh Episode", "2026-01-02")
	for _, fn := range []string{existingFn, freshFn} {
		if err := os.WriteFile(filepath.Join(tmpDir, fn), fakeMP3Payload(4096), 0666); err != nil {
			t.Fatal(err)
		}
	}

	db, err := openDB(dbFileName)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec(`INSERT INTO downloads (filename, hash, first_seen, last_seen) VALUES (?, 'stalehash', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');`, existingFn); err != nil {
		t.Fatal(err)
	}

	updateDatabaseForDownloads()

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM downloads;`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("downloads count = %d (err=%v), want 2", count, err)
	}
	wantExistingHash, _, _ := hashFromFilename(existingFn)
	var gotHash, gotFirst, gotLast string
	if err := db.QueryRow(`SELECT hash, first_seen, last_seen FROM downloads WHERE filename = ?;`, existingFn).Scan(&gotHash, &gotFirst, &gotLast); err != nil {
		t.Fatal(err)
	}
	if gotHash != wantExistingHash || gotFirst != "2026-01-01T00:00:00Z" || gotLast != ts {
		t.Fatalf("existing row got hash=%q first=%q last=%q, want hash=%q first=2026-01-01T00:00:00Z last=%q",
			gotHash, gotFirst, gotLast, wantExistingHash, ts)
	}
}
