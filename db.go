package main

import (
	"crypto/md5"
	"database/sql"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	strip "github.com/grokify/html-strip-tags-go" // Lift of stripTags from html/template package
	_ "github.com/mattn/go-sqlite3"
)

type latestPodResult struct {
	author          sql.NullString
	title           sql.NullString
	published       sql.NullString
	podcast_title   sql.NullString
	dateForFilename sql.NullString
	hash            sql.NullString
	file            sql.NullString
}

// nullStrToStr is a utility function to convert a NullString to a string
func nullStrToStr(s sql.NullString) string {
	if s.Valid {
		return s.String
	} else {
		return "?"
	}
}

// checkStr does a bit of validation on strings
func checkStr(str string, nameOfStr string) {
	// The title needs to have string length after stripping of at least 3 characters otherwise we bail
	strLen := len(strings.TrimSpace(str))

	if strLen < 3 {
		log.Panicf("%s of %s (len %v) doesn't seem sensible, bailing", nameOfStr, str, strLen)
	}
}

// nullWrap is a utility function to convert a string to NullString if empty
// Lifted from: https://stackoverflow.com/questions/40266633/golang-insert-null-into-sql-instead-of-empty-string
func nullWrap(s string) sql.NullString {
	if len(strings.TrimSpace(s)) == 0 {
		return sql.NullString{}
	}
	// implied else
	return sql.NullString{
		String: s,
		Valid:  true,
	}
}

// parsePositiveInt64 parses a decimal integer string and returns it only when
// strictly positive; missing, invalid, or non-positive values return 0.
func parsePositiveInt64(s string) int64 {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

func nullPositiveInt64(n int64) sql.NullInt64 {
	if n <= 0 {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: n, Valid: true}
}

// dbBusyTimeoutMs is how long a connection waits on a locked database before
// giving up with "database is locked". The go-sqlite3 driver already defaults
// to 5000, and that was not enough: the 2026-12-12 16:00 run panicked at
// startup while another gopodder process was part-way through a tagging pass
// (see tagThosePods, which no longer holds a cursor open while it tags). A
// batch job loses nothing by waiting longer, so wait up to a minute.
const dbBusyTimeoutMs = 60000

// openDB opens a SQLite database with the dbBusyTimeoutMs busy timeout so
// lock contention (e.g. a cron run overlapping an interactive session, a
// backup or an ad-hoc sqlite3 shell) waits instead of failing.
func openDB(path string) (*sql.DB, error) {
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	return sql.Open(sqlite3, fmt.Sprintf("%s%s_busy_timeout=%d", path, sep, dbBusyTimeoutMs))
}

// createTablesIfNotExist creates our SQLite db and tables if they do not exist
func createTablesIfNotExist() {
	/*
		select * from podcasts where title is null;
		select * from episodes where podcast_title is null;
	*/

	createPodcasts := `
	CREATE TABLE IF NOT EXISTS podcasts (
		title TEXT PRIMARY KEY,
		author TEXT,
		description TEXT,
		language TEXT,
		link TEXT,
		category TEXT,
		first_seen TEXT NOT NULL,
		last_seen TEXT NOT NULL,
		url TEXT -- feed URL from the config file, backfilled on each parse
	);
	`

	createEpisodes := `
	CREATE TABLE IF NOT EXISTS episodes (
		author TEXT,
		description TEXT,
		episode INTEGER,
		file TEXT,
		format TEXT,
		guid TEXT,
		link TEXT,
		published TEXT,
		title TEXT,
		updated TEXT,
		-- these are our own internally-generated data
		first_seen TEXT,
		last_seen TEXT,
		podcast_title TEXT, -- we will join on this
		podcastname_episodename_hash TEXT PRIMARY KEY,
		file_url_hash TEXT,
		enclosure_length INTEGER
	);
	`

	createInteractiveEpisodes := `
	CREATE TABLE IF NOT EXISTS interactive_episodes (
		author TEXT,
		description TEXT,
		episode INTEGER,
		file TEXT,
		format TEXT,
		guid TEXT,
		link TEXT,
		published TEXT,
		title TEXT,
		updated TEXT,
		first_seen TEXT NOT NULL,
		last_seen TEXT NOT NULL,
		podcast_title TEXT NOT NULL,
		podcastname_episodename_hash TEXT PRIMARY KEY,
		file_url_hash TEXT
	);
	`

	createInteractiveEpisodesPodcastIdx := `
	CREATE INDEX IF NOT EXISTS idx_interactive_episodes_podcast_title
	ON interactive_episodes (podcast_title);
	`

	createEpisodesFileUrlHashIdx := `
	CREATE INDEX IF NOT EXISTS idx_episodes_file_url_hash
	ON episodes (file_url_hash);
	`

	// The last_seen refresh in podEpisodesIntoDatabase now updates by primary
	// key, so this index is no longer needed for the parse hot path; kept for
	// ad-hoc title lookups.
	createEpisodesTitleIdx := `
	CREATE INDEX IF NOT EXISTS idx_episodes_title
	ON episodes (title);
	`

	createInteractiveEpisodesFileUrlHashIdx := `
	CREATE INDEX IF NOT EXISTS idx_interactive_episodes_file_url_hash
	ON interactive_episodes (file_url_hash);
	`

	// Serves the guid-sibling lookup in podEpisodesIntoDatabase (retitle/
	// rename fallback on an episode-hash miss).
	createEpisodesPodcastGuidIdx := `
	CREATE INDEX IF NOT EXISTS idx_episodes_podcast_guid
	ON episodes (podcast_title, guid);
	`

	createDownloaded := `
	CREATE TABLE IF NOT EXISTS downloads (
		filename TEXT PRIMARY KEY,
		hash TEXT NOT NULL,
		first_seen TEXT NOT NULL,
		last_seen TEXT NOT NULL,
		tagged_at TEXT DEFAULT NULL
	);
	`

	createArchivedEpisodes := `
	CREATE TABLE IF NOT EXISTS archived_episodes (
		podcastname_episodename_hash TEXT PRIMARY KEY,
		archived_path TEXT,
		archived_at TEXT NOT NULL
	);
	`

	createArchivedEpisodesPathIdx := `
	CREATE INDEX IF NOT EXISTS idx_archived_episodes_path
	ON archived_episodes (archived_path);
	`

	// Audit trail of episodes the download pass refused as retitle duplicates
	// (see skip.go); one row per skipped episode, refreshed on every run that
	// skips it again.
	createSkippedEpisodes := `
	CREATE TABLE IF NOT EXISTS skipped_episodes (
		podcastname_episodename_hash TEXT PRIMARY KEY,
		podcast_title TEXT,
		title TEXT,
		guid TEXT,
		matched_episode_hash TEXT,
		matched_title TEXT,
		reason TEXT,
		first_skipped TEXT NOT NULL,
		last_skipped TEXT NOT NULL
	);
	`

	// Tracks definite per-episode download failures (4xx, tiny body, text/*)
	// keyed on episode hash and the md5 of the failing enclosure URL. After
	// downloadMaxFailures attempts on the same URL, planDownloads skips the
	// episode until a feed parse refreshes episodes.file to a different URL.
	createDownloadFailures := `
	CREATE TABLE IF NOT EXISTS download_failures (
		podcastname_episodename_hash TEXT PRIMARY KEY,
		file_url_hash TEXT,
		attempts INTEGER NOT NULL,
		last_error TEXT,
		first_failed TEXT NOT NULL,
		last_failed TEXT NOT NULL
	);
	`

	db, err := openDB(dbFileName)
	checkErr(err)

	if err == nil {
		defer db.Close()

		for _, ddl := range []string{
			createPodcasts,
			createEpisodes,
			createInteractiveEpisodes,
			createInteractiveEpisodesPodcastIdx,
			createEpisodesFileUrlHashIdx,
			createEpisodesTitleIdx,
			createInteractiveEpisodesFileUrlHashIdx,
			createEpisodesPodcastGuidIdx,
			createDownloaded,
			createArchivedEpisodes,
			createArchivedEpisodesPathIdx,
			createSkippedEpisodes,
			createDownloadFailures,
		} {
			_, err = db.Exec(ddl)
			checkErr(err)
		}

		// Clean up historical rows with NULL or empty podcast_title
		_, err = db.Exec(`DELETE FROM episodes WHERE podcast_title IS NULL OR TRIM(podcast_title) = '';`)
		checkErr(err)
		_, err = db.Exec(`DELETE FROM interactive_episodes WHERE podcast_title IS NULL OR TRIM(podcast_title) = '';`)
		checkErr(err)

		// Migration: dbs created before 2026-07-30 lack podcasts.url
		var hasURLCol int
		checkErr(db.QueryRow(`SELECT count(*) FROM pragma_table_info('podcasts') WHERE name = 'url';`).Scan(&hasURLCol))
		if hasURLCol == 0 {
			_, err = db.Exec(`ALTER TABLE podcasts ADD COLUMN url TEXT;`)
			checkErr(err)
		}

		// Migration: dbs created before 2026-12-19 lack episodes.enclosure_length
		var hasEncLenCol int
		checkErr(db.QueryRow(`SELECT count(*) FROM pragma_table_info('episodes') WHERE name = 'enclosure_length';`).Scan(&hasEncLenCol))
		if hasEncLenCol == 0 {
			_, err = db.Exec(`ALTER TABLE episodes ADD COLUMN enclosure_length INTEGER;`)
			checkErr(err)
		}
	}
}

// A feed title we have never seen is only treated as a NEW podcast after a
// rename check: if at least this many of the feed's episode guids — and at
// least half of them — already belong to one existing podcast, the feed is
// that podcast under a new name (2026-07-09: BBC retitled "Arts & Ideas" to
// "Free Thinking" and 1,486 episodes were queued for re-download).
const renameMinGuidMatches = 3

// detectPodcastRename reports which existing podcast (if any) the incoming
// feed is a rename of, by counting how many of the feed's episode guids sit
// on that podcast's episode rows. Returns "" when no podcast qualifies. Only
// titles that still have a podcasts row count: orphaned episode rows can't be
// renamed in place coherently, and the cross-podcast guard in skip.go still
// protects their files from re-download.
func detectPodcastRename(tx *sql.Tx, newTitle string, episodes []M) (oldTitle string, matched int, total int) {
	guidSet := make(map[string]bool)
	for idx := range episodes {
		if g, ok := episodes[idx][guid].(string); ok {
			if g = strings.TrimSpace(g); g != "" {
				guidSet[g] = true
			}
		}
	}
	total = len(guidSet)
	if total < renameMinGuidMatches {
		return "", 0, total
	}

	guids := make([]string, 0, total)
	for g := range guidSet {
		guids = append(guids, g)
	}

	// Chunked IN(...) to stay clear of SQLite's bound-parameter limit.
	counts := make(map[string]int)
	const chunkSize = 500
	for start := 0; start < len(guids); start += chunkSize {
		chunk := guids[start:min(start+chunkSize, len(guids))]
		args := make([]interface{}, len(chunk))
		for i, g := range chunk {
			args[i] = g
		}
		rows, err := tx.Query(`
			SELECT podcast_title, COUNT(DISTINCT guid)
			FROM episodes
			WHERE podcast_title IS NOT NULL
			AND guid IN (?`+strings.Repeat(",?", len(chunk)-1)+`)
			GROUP BY podcast_title
			;`, args...)
		checkErr(err)
		for rows.Next() {
			var t string
			var n int
			checkErr(rows.Scan(&t, &n))
			counts[t] += n
		}
		checkErr(rows.Err())
	}

	best, bestCount := "", 0
	for t, n := range counts {
		if t != newTitle && (n > bestCount || (n == bestCount && t < best)) {
			best, bestCount = t, n
		}
	}
	if bestCount < renameMinGuidMatches || bestCount*2 < total {
		return "", 0, total
	}

	var inPodcasts int
	checkErr(tx.QueryRow(`SELECT count(*) FROM podcasts WHERE title = ?;`, best).Scan(&inPodcasts))
	if inPodcasts == 0 {
		return "", 0, total
	}
	return best, bestCount, total
}

// renamePodcastInPlace rewrites oldTitle to the feed's current title on the
// podcasts row and on every episode row's podcast_title. The episode hashes
// (podcastname_episodename_hash) are deliberately NOT recomputed: the hash is
// the stable identity that ties a row to its file on disk and to the archive
// registry, and the files keep their old-name filenames.
func renamePodcastInPlace(tx *sql.Tx, oldTitle string, pod map[string]string) {
	_, err := tx.Exec(`
		UPDATE podcasts
		SET title = ?, author = ?, category = ?, description = ?,
			language = ?, link = ?, last_seen = ?, url = COALESCE(?, url)
		WHERE title = ?
		;`,
		nullWrap(pod[title]),
		nullWrap(pod[author]),
		nullWrap(pod[category]),
		nullWrap(pod[description]),
		nullWrap(pod[language_]),
		nullWrap(pod[link]),
		ts,
		nullWrap(pod[feedURL]),
		oldTitle,
	)
	checkErr(err)
	_, err = tx.Exec(`UPDATE episodes SET podcast_title = ? WHERE podcast_title = ?;`, pod[title], oldTitle)
	checkErr(err)
	_, err = tx.Exec(`UPDATE interactive_episodes SET podcast_title = ? WHERE podcast_title = ?;`, pod[title], oldTitle)
	checkErr(err)
}

// podcastTitlesByURL returns feed URL → podcast title for every podcasts row
// with a url recorded (backfilled on each parse run since 2026-07-30)
func podcastTitlesByURL() map[string]string {
	db, err := openDB(dbFileName)
	checkErr(err)
	defer db.Close()

	rows, err := db.Query(`SELECT url, title FROM podcasts WHERE url IS NOT NULL AND title IS NOT NULL;`)
	checkErr(err)
	defer rows.Close()

	m := make(map[string]string)
	for rows.Next() {
		var url, t string
		checkErr(rows.Scan(&url, &t))
		m[url] = t
	}
	checkErr(rows.Err())
	return m
}

// findTitleSibling returns the episode hash of an existing same-podcast row
// with the IDENTICAL episode title, or "". This restores the pre-rename
// identity semantics: the episode hash is md5(podcast title + episode
// title), so a same-(podcast, title) feed item always collapsed into the
// existing row — repeats re-entering the feed with a fresh guid and their
// re-broadcast date (BBC does this constantly) were refreshed, never
// re-inserted. After a podcast rename the old rows keep their old-name
// hashes, so without this fallback every such repeat mints a fileless twin
// row that gets re-downloaded (the 2026-07-09 residual: 26 of 45 queued).
func findTitleSibling(stmt *sql.Stmt, podTitle string, ep map[string]string) string {
	if strings.TrimSpace(ep[title]) == "" {
		return ""
	}
	var hash string
	err := stmt.QueryRow(podTitle, ep[title]).Scan(&hash)
	if err == sql.ErrNoRows {
		return ""
	}
	checkErr(err)
	return hash
}

// findGuidSibling returns the episode hash of an existing same-podcast row
// that the incoming episode is a retitle of: same guid, corroborated by the
// same published date or a materially overlapping title. "" when there is no
// such row. The corroboration hedges against feeds that reuse junk guids —
// stricter than the download-time rule 1 in skip.go, which trusts a
// same-(podcast, guid) match outright.
func findGuidSibling(stmt *sql.Stmt, podTitle string, ep map[string]string) string {
	if strings.TrimSpace(ep[guid]) == "" {
		return ""
	}
	rows, err := stmt.Query(podTitle, ep[guid])
	checkErr(err)
	defer rows.Close()

	epDate := publishedDate10(ep[published])
	for rows.Next() {
		var hash, rowTitle, rowPublished string
		checkErr(rows.Scan(&hash, &rowTitle, &rowPublished))
		if (epDate != "" && epDate == publishedDate10(rowPublished)) ||
			materialTitleOverlap(ep[title], rowTitle) {
			return hash
		}
	}
	checkErr(rows.Err())
	return ""
}

// podEpisodesIntoDatabase adds the podcast metadata to the db.
//
// All writes for one feed are wrapped in a single transaction, and the
// per-episode statements are prepared once and reused. Previously every episode
// produced ~2 autocommitted writes (a last_seen UPDATE plus an
// interactive_episodes upsert), each forcing its own fsync — the dominant cost
// of a parse on the local ZFS pool. Batching turns that into one commit per
// feed. The SQL and the insert/update/upsert decision logic are unchanged, so
// the resulting rows are identical to the previous autocommit version; the only
// behavioural difference is that a feed's writes are now atomic (all-or-nothing
// if an error aborts mid-feed). The caller owns db and must not have it closed.
func podEpisodesIntoDatabase(db *sql.DB, pod map[string]string, episodes []M) {

	// For the podcast
	// 1. Is it in the db?
	//   If yes then update the last seen timestamp
	//   If no then add it to the db

	tx, err := db.Begin()
	checkErr(err)
	committed := false
	defer func() {
		// No-op once Commit has succeeded; otherwise unwind the feed's writes.
		if !committed {
			_ = tx.Rollback()
		}
	}()

	// 1. Is it in the db?
	rows, err := tx.Query(`
		SELECT count(*) AS COUNT
		FROM podcasts
		WHERE podcasts.title=?
		;`, pod[title])
	checkErr(err)

	var count int
	for rows.Next() {
		err = rows.Scan(&count)
		checkErr(err)
	}

	if count > 1 {
		log.Panicln(pod[title], "is in the db more than once, this should not happen")
	}

	//   If yes then update the last seen timestamp
	if count == 1 {
		if verbose {
			log.Println(pod[title], "is already in the db")
		}

		// COALESCE keeps any previously recorded feed URL when this parse
		// didn't come with one (e.g. rows written by tests or older runs)
		res, err := tx.Exec(`
			UPDATE podcasts
			SET last_seen = ?, url = COALESCE(?, url)
			WHERE title = ?
			;`, ts, nullWrap(pod[feedURL]), pod[title])
		checkErr(err)

		affected, err := res.RowsAffected()
		checkErr(err)

		if verbose {
			log.Println(affected, "rows updated (last_seen)")
		}
	}

	// If no then add it to the db — unless the feed's episode guids say this
	// is an existing podcast under a new name, in which case rename in place
	// (episode hashes, and hence the tie to files on disk, stay stable).
	renameAlertMsg := ""
	if count == 0 {
		// Check the title isn't nonsense
		checkStr(pod[title], title)

		if oldTitle, matched, total := detectPodcastRename(tx, pod[title], episodes); oldTitle != "" {
			// The feed URL is deliberately left out: private feed URLs carry
			// the subscriber's access token, and alerts.log exists to be
			// forwarded or read elsewhere. The two titles identify the feed.
			renameAlertMsg = fmt.Sprintf("podcast renamed in place: %q -> %q (%d/%d feed guids matched)",
				oldTitle, pod[title], matched, total)
			renamePodcastInPlace(tx, oldTitle, pod)
			count = 1
		}
	}

	if count == 0 {
		log.Println(pod[title], "is not in the db and seems to be a new podcast, adding")

		// We wrap these because we don't want empty strings in the db ideally
		res, err := tx.Exec(`
			INSERT INTO podcasts
			(author, category, description, language, link, title, first_seen, last_seen, url)
			VALUES
			(?, ?, ?, ?, ?, ?, ?, ?, ?)
			;`,
			nullWrap(pod[author]),
			nullWrap(pod[category]),
			nullWrap(pod[description]),
			nullWrap(pod[language_]),
			nullWrap(pod[link]),
			nullWrap(pod[title]),
			ts,
			ts,
			nullWrap(pod[feedURL]),
		)
		checkErr(err)

		idx, err := res.LastInsertId()
		checkErr(err)
		if verbose {
			log.Println("insert id for podcast", pod[title], "is", idx)
		}
	}

	// For the episodes
	// Is it in the db?
	//   If yes then update the last seen timestamp
	//   If no then add it to the db
	//
	// Prepare the per-episode statements once and reuse them for every episode
	// in this feed/transaction, rather than re-preparing inside the loop.
	epCountStmt, err := tx.Prepare(`
		SELECT count(*) AS COUNT
		FROM episodes
		WHERE podcastname_episodename_hash=?
		;`)
	checkErr(err)
	defer epCountStmt.Close()

	// Refresh last_seen and mutable enclosure metadata by primary key.
	// file_url_hash and guid stay immutable: file_url_hash identifies legacy-
	// named files on disk, and guid is the identity rule 1 relies on.
	// Matching on title alone (as this used to) refreshed every same-titled
	// row across ALL podcasts — retitled podcasts' leftover rows (e.g.
	// "Aufhebunga Bunga (Patreon)" after the feed became "Bungacast") were
	// kept looking feed-fresh forever, which broke any logic using last_seen
	// to tell live rows from stale ones.
	epUpdateStmt, err := tx.Prepare(`
		UPDATE episodes
		SET last_seen = ?,
		    file    = COALESCE(NULLIF(?, ''), file),
		    format  = COALESCE(NULLIF(?, ''), format),
		    updated = COALESCE(NULLIF(?, ''), updated),
		    enclosure_length = CASE WHEN ? > 0 THEN ? ELSE enclosure_length END
		WHERE podcastname_episodename_hash = ?
		;`)
	checkErr(err)
	defer epUpdateStmt.Close()

	// Same-podcast rows sharing an incoming episode's guid, for the retitle/
	// rename fallback when the episode hash misses. Ordered for determinism
	// when a guid-abusing feed yields several candidates.
	epGuidLookupStmt, err := tx.Prepare(`
		SELECT podcastname_episodename_hash, IFNULL(title, ''),
			IFNULL(published, IFNULL(first_seen, ''))
		FROM episodes
		WHERE podcast_title = ? AND guid = ?
		ORDER BY podcastname_episodename_hash
		;`)
	checkErr(err)
	defer epGuidLookupStmt.Close()

	// Same-podcast row with the identical episode title, for the repeat
	// fallback when both the hash and the guid miss (see findTitleSibling).
	// ORDER BY for determinism when historical twins share a title.
	epTitleLookupStmt, err := tx.Prepare(`
		SELECT podcastname_episodename_hash
		FROM episodes
		WHERE podcast_title = ? AND title = ?
		ORDER BY podcastname_episodename_hash
		LIMIT 1
		;`)
	checkErr(err)
	defer epTitleLookupStmt.Close()

	epInsertStmt, err := tx.Prepare(`
		INSERT INTO episodes (
			author, description, episode,
			file, format, guid,
			link, published, title,
			updated, first_seen, last_seen,
			podcast_title, podcastname_episodename_hash, file_url_hash,
			enclosure_length
		) VALUES (
			?, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?, ?, ?,
			?
		);`)
	checkErr(err)
	defer epInsertStmt.Close()

	interStmt, err := tx.Prepare(interactiveEpisodeUpsertSQL)
	checkErr(err)
	defer interStmt.Close()

	guidRefreshed := 0

	for idx := range episodes {
		// Do some type conversion map[string]interface{} to map[string]string
		ep := make(map[string]string)

		for k, v := range episodes[idx] {
			// Below is safer expansion of
			// ep[k] = v.(string)

			if v == nil {
				ep[k] = ""
				continue
			}
			strVal, ok := v.(string)
			if !ok {
				ep[k] = fmt.Sprintf("%v", v)
				continue
			}
			ep[k] = strVal
		}

		podcastNameEpisodeName := pod[title] + ep[title]
		podcastNameEpisodenameHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastNameEpisodeName)))
		fileUrlHash := fmt.Sprintf("%x", md5.Sum([]byte(ep[file])))

		// Make sure description does not contain HTML
		ep[description] = strip.StripTags(ep[description])

		// Is it in the db?
		rows, err := epCountStmt.Query(podcastNameEpisodenameHash)
		checkErr(err)

		var count int
		for rows.Next() {
			err = rows.Scan(&count)
			checkErr(err)
		}

		if count > 1 {
			log.Panicln(ep[title], "is in the db more than once, this should not happen")
		}

		// A hash miss can still be a known episode: the hash embeds the
		// podcast and episode titles, so a retitle — or a whole-podcast
		// rename, just applied above — mints a fresh hash for an episode
		// whose row (and file on disk) we already have. A corroborated
		// same-(podcast, guid) sibling, or failing that a same-(podcast,
		// title) sibling (a repeat re-entering the feed under a fresh guid),
		// keeps that row's identity instead of inserting a twin that would
		// be re-downloaded.
		if count == 0 {
			sibling := findGuidSibling(epGuidLookupStmt, pod[title], ep)
			if sibling == "" {
				sibling = findTitleSibling(epTitleLookupStmt, pod[title], ep)
			}
			if sibling != "" {
				if verbose {
					log.Printf("episode %q matches existing row %s by guid/title, refreshing in place", ep[title], sibling)
				}
				podcastNameEpisodenameHash = sibling
				guidRefreshed++
				count = 1
			}
		}

		encLen := parsePositiveInt64(ep[enclosureLength])

		if count == 1 {
			if verbose {
				log.Println(ep[title], "is already in the db")
			}

			res, err := epUpdateStmt.Exec(
				ts,
				strings.TrimSpace(ep[file]),
				strings.TrimSpace(ep[format]),
				strings.TrimSpace(ep[updated]),
				encLen,
				encLen,
				podcastNameEpisodenameHash,
			)
			checkErr(err)

			affected, err := res.RowsAffected()
			checkErr(err)

			if verbose {
				log.Println(affected, "rows updated (last_seen)")
			}
		}

		if count == 0 {
			// Let's do some validation here so we don't put garbage in the database
			checkStr(pod[title], title)

			// From author ... updated are just the keys in the episode map
			if verbose {
				log.Println(ep)
			}

			res, err := epInsertStmt.Exec(
				nullWrap(ep[author]),
				nullWrap(ep[description]),
				nullWrap(ep[episode]),
				nullWrap(ep[file]),
				nullWrap(ep[format]),
				nullWrap(ep[guid]),
				nullWrap(ep[link]),
				nullWrap(ep[published]),
				nullWrap(ep[title]),
				nullWrap(ep[updated]),
				ts,
				ts,
				nullWrap(pod[title]),
				podcastNameEpisodenameHash,
				fileUrlHash,
				nullPositiveInt64(encLen),
			)
			checkErr(err)

			idx, err := res.LastInsertId()
			checkErr(err)
			if verbose {
				log.Println("insert id for episode", ep[title], "is", idx)
			}
		}

		err = execInteractiveUpsert(interStmt, pod[title], ep, podcastNameEpisodenameHash, fileUrlHash)
		checkErr(err)
	}

	if guidRefreshed > 0 {
		log.Printf("%d episode(s) of %q matched existing rows by guid or title (retitle/rename/repeat) and were refreshed in place", guidRefreshed, pod[title])
	}

	checkErr(tx.Commit())
	committed = true
	if renameAlertMsg != "" {
		appendAlert(renameAlertMsg)
	}
}

// interactiveEpisodeUpsertSQL upserts a row into interactive_episodes. It is
// shared by the batch parse path (prepared once per feed on a *sql.Tx) and by
// the interactive importer (prepared per call on a *sql.DB), so the two paths
// stay in lockstep.
const interactiveEpisodeUpsertSQL = `
	INSERT INTO interactive_episodes (
		author, description, episode,
		file, format, guid,
		link, published, title,
		updated, first_seen, last_seen,
		podcast_title, podcastname_episodename_hash, file_url_hash
	) VALUES (
		?, ?, ?,
		?, ?, ?,
		?, ?, ?,
		?, ?, ?,
		?, ?, ?
	)
	ON CONFLICT(podcastname_episodename_hash) DO UPDATE SET
		author = excluded.author,
		description = excluded.description,
		episode = excluded.episode,
		file = excluded.file,
		format = excluded.format,
		guid = excluded.guid,
		link = excluded.link,
		published = excluded.published,
		title = excluded.title,
		updated = excluded.updated,
		podcast_title = excluded.podcast_title,
		file_url_hash = excluded.file_url_hash,
		last_seen = excluded.last_seen
	;`

// execInteractiveUpsert runs interactiveEpisodeUpsertSQL against an
// already-prepared statement (prepared from either a *sql.DB or a *sql.Tx). The
// argument order matches the placeholders in interactiveEpisodeUpsertSQL.
func execInteractiveUpsert(stmt *sql.Stmt, podTitle string, ep map[string]string, podcastNameEpisodenameHash string, fileUrlHash string) error {
	_, err := stmt.Exec(
		nullWrap(ep[author]),
		nullWrap(ep[description]),
		nullWrap(ep[episode]),
		nullWrap(ep[file]),
		nullWrap(ep[format]),
		nullWrap(ep[guid]),
		nullWrap(ep[link]),
		nullWrap(ep[published]),
		nullWrap(ep[title]),
		nullWrap(ep[updated]),
		ts,
		ts,
		podTitle,
		podcastNameEpisodenameHash,
		fileUrlHash,
	)
	return err
}

func upsertInteractiveEpisodeRecord(db *sql.DB, podTitle string, ep map[string]string, podcastNameEpisodenameHash string, fileUrlHash string) error {
	stmt, err := db.Prepare(interactiveEpisodeUpsertSQL)
	if err != nil {
		return err
	}
	defer stmt.Close()

	return execInteractiveUpsert(stmt, podTitle, ep, podcastNameEpisodenameHash, fileUrlHash)
}

func storeParsedFeedInInteractiveTable(pod map[string]string, episodes []M) error {
	podTitle := strings.TrimSpace(pod[title])
	if podTitle == "" {
		return fmt.Errorf("podcast title is empty")
	}

	db, err := openDB(dbFileName)
	if err != nil {
		return err
	}
	defer db.Close()

	for idx := range episodes {
		ep := make(map[string]string)
		for key, value := range episodes[idx] {
			if value == nil {
				ep[key] = ""
				continue
			}
			strVal, ok := value.(string)
			if !ok {
				ep[key] = ""
				continue
			}
			ep[key] = strVal
		}

		podcastNameEpisodeName := podTitle + ep[title]
		podcastNameEpisodenameHash := fmt.Sprintf("%x", md5.Sum([]byte(podcastNameEpisodeName)))
		fileUrlHash := fmt.Sprintf("%x", md5.Sum([]byte(ep[file])))
		ep[description] = strip.StripTags(ep[description])

		err = upsertInteractiveEpisodeRecord(db, podTitle, ep, podcastNameEpisodenameHash, fileUrlHash)
		if err != nil {
			return err
		}
	}

	return nil
}

func recordInteractiveDownload(downloadPath string) error {
	filename := strings.TrimSpace(filepath.Base(downloadPath))
	if filename == "" {
		return fmt.Errorf("download path does not contain a filename")
	}

	hash, err := hashFromDownloadFilename(filename)
	if err != nil {
		return err
	}

	db, err := openDB(dbFileName)
	if err != nil {
		return err
	}
	defer db.Close()

	_, err = db.Exec(`
		INSERT INTO downloads
		(filename, hash, first_seen, last_seen, tagged_at)
		VALUES
		(?, ?, ?, ?, ?)
		ON CONFLICT(filename) DO UPDATE SET
			hash = excluded.hash,
			last_seen = excluded.last_seen,
			tagged_at = excluded.tagged_at
		;`,
		filename,
		hash,
		ts,
		ts,
		ts,
	)
	return err
}

func hashFromDownloadFilename(filename string) (string, error) {
	parsedA := strings.ReplaceAll(filename, ".", "-")
	parsedB := strings.Split(parsedA, "-")
	nParsedB := len(parsedB)

	if nParsedB < 2 {
		return "", fmt.Errorf("unexpected filename format: %s", filename)
	}

	hash := strings.TrimSpace(parsedB[nParsedB-2 : nParsedB-1][0])
	if hash == "" {
		return "", fmt.Errorf("missing hash in filename: %s", filename)
	}

	return hash, nil
}

// updateDatabaseForDownloads updates the db to record the pods downloaded as downloaded
func updateDatabaseForDownloads() {
	cwd := getCwd()
	fmt.Printf("Note: updating db with downloaded files in %s\n", cwd)

	// Get files
	files := sensibleFilesInDir(cwd).ToSlice()

	// Open db
	db, err := openDB(dbFileName)
	checkErr(err)
	defer db.Close()

	tx, err := db.Begin()
	checkErr(err)
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	// Load existing filenames once so the loop only needs two prepared
	// statements (UPDATE and INSERT) inside a single transaction.
	existing := make(map[string]bool)
	rows, err := tx.Query(`SELECT filename FROM downloads;`)
	checkErr(err)
	for rows.Next() {
		var fn string
		checkErr(rows.Scan(&fn))
		existing[fn] = true
	}
	checkErr(rows.Err())
	checkErr(rows.Close())

	updateStmt, err := tx.Prepare(`
		UPDATE downloads
		SET hash = ?, last_seen = ?
		WHERE filename = ?
		;`)
	checkErr(err)
	defer updateStmt.Close()

	insertStmt, err := tx.Prepare(`
		INSERT INTO downloads
		(filename, hash, first_seen, last_seen)
		VALUES
		(?, ?, ?, ?)
		;`)
	checkErr(err)
	defer insertStmt.Close()

	// Update or insert as appropriate
	for _, file := range files {
		fileStr := fmt.Sprintf("%v", file)
		hash, _, err := hashFromFilename(fileStr)
		if err != nil {
			log.Printf("skipping file %s: %v", fileStr, err)
			continue
		}

		if existing[fileStr] {
			res, err := updateStmt.Exec(hash, ts, fileStr)
			checkErr(err)

			affected, err := res.RowsAffected()
			checkErr(err)

			if verbose {
				log.Println(affected, "rows updated (last_seen)")
			}
		} else {
			log.Println(fileStr, "is not in the db and seems to be a fresh download, adding")

			res, err := insertStmt.Exec(fileStr, hash, ts, ts)
			checkErr(err)

			idx, err := res.LastInsertId()
			checkErr(err)

			if verbose {
				log.Println("insert id for podcast download", fileStr, "is", idx)
			}
			existing[fileStr] = true
		}
	}

	checkErr(tx.Commit())
	committed = true

	// Could check to see if anything has unexpectedly disappeared but this seems pointless hence not done
}

// skippedEpisodeRecord is one download-pass retitle skip destined for the
// skipped_episodes audit table.
type skippedEpisodeRecord struct {
	episodeHash  string
	podcastTitle string
	title        string
	guid         string
	matchedHash  string
	matchedTitle string
	reason       string
}

// recordSkippedEpisodes upserts the run's retitle skips into skipped_episodes
// in one transaction: new skips get first_skipped, repeat skips refresh
// last_skipped and the match details.
func recordSkippedEpisodes(records []skippedEpisodeRecord) error {
	if len(records) == 0 {
		return nil
	}
	db, err := openDB(dbFileName)
	if err != nil {
		return err
	}
	defer db.Close()

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`
		INSERT INTO skipped_episodes
			(podcastname_episodename_hash, podcast_title, title, guid,
			 matched_episode_hash, matched_title, reason, first_skipped, last_skipped)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(podcastname_episodename_hash) DO UPDATE SET
			matched_episode_hash = excluded.matched_episode_hash,
			matched_title = excluded.matched_title,
			reason = excluded.reason,
			last_skipped = excluded.last_skipped
		;`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, r := range records {
		if _, err := stmt.Exec(r.episodeHash, r.podcastTitle, r.title, r.guid,
			r.matchedHash, r.matchedTitle, r.reason, ts, ts); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// downloadFailure is one row of the download_failures table.
type downloadFailure struct {
	episodeHash string
	fileURLHash string
	attempts    int
	lastError   string
	firstFailed string
	lastFailed  string
}

// fetchDownloadFailures returns all rows from download_failures keyed by
// episode hash. Returns an empty map if the table does not exist yet.
func fetchDownloadFailures(dbFile string) map[string]downloadFailure {
	out := make(map[string]downloadFailure)
	db, err := openDB(dbFile)
	checkErr(err)
	if err == nil {
		defer db.Close()
	}

	rows, err := db.Query(`
		SELECT podcastname_episodename_hash, IFNULL(file_url_hash, ''),
		       attempts, IFNULL(last_error, ''), first_failed, last_failed
		FROM download_failures;`)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no such table") {
			return out
		}
		checkErr(err)
		return out
	}
	defer rows.Close()

	for rows.Next() {
		var f downloadFailure
		checkErr(rows.Scan(&f.episodeHash, &f.fileURLHash, &f.attempts, &f.lastError, &f.firstFailed, &f.lastFailed))
		out[f.episodeHash] = f
	}
	checkErr(rows.Err())
	return out
}

// recordDownloadFailure increments the definite failure counter for episodeHash
// on urlHash, resetting to 1 if the URL has changed since the previous failure.
func recordDownloadFailure(db *sql.DB, episodeHash, urlHash, lastErr string) error {
	_, err := db.Exec(`
		INSERT INTO download_failures
			(podcastname_episodename_hash, file_url_hash, attempts, last_error, first_failed, last_failed)
		VALUES (?, ?, 1, ?, ?, ?)
		ON CONFLICT(podcastname_episodename_hash) DO UPDATE SET
			attempts = CASE WHEN download_failures.file_url_hash = excluded.file_url_hash
			                THEN download_failures.attempts + 1
			                ELSE 1 END,
			first_failed = CASE WHEN download_failures.file_url_hash = excluded.file_url_hash
			                    THEN download_failures.first_failed
			                    ELSE excluded.first_failed END,
			file_url_hash = excluded.file_url_hash,
			last_error = excluded.last_error,
			last_failed = excluded.last_failed
		;`,
		episodeHash, urlHash, lastErr, ts, ts,
	)
	return err
}

// recordDownloadFailureAtThreshold writes a download_failures row at
// downloadMaxFailures within an existing transaction (used when retiring dead
// stubs so planDownloads immediately stops retrying the dead URL).
func recordDownloadFailureAtThreshold(tx *sql.Tx, episodeHash, urlHash, lastErr string) error {
	_, err := tx.Exec(`
		INSERT INTO download_failures
			(podcastname_episodename_hash, file_url_hash, attempts, last_error, first_failed, last_failed)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(podcastname_episodename_hash) DO UPDATE SET
			file_url_hash = excluded.file_url_hash,
			attempts = excluded.attempts,
			last_error = excluded.last_error,
			last_failed = excluded.last_failed
		;`,
		episodeHash, urlHash, downloadMaxFailures, lastErr, ts, ts,
	)
	return err
}

// clearDownloadFailure removes any recorded download failure once an episode
// succeeds.
func clearDownloadFailure(db *sql.DB, episodeHash string) error {
	_, err := db.Exec(`DELETE FROM download_failures WHERE podcastname_episodename_hash = ?;`, episodeHash)
	return err
}
