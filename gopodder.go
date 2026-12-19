////
// gopodder
//
// To build:
// go build gopodder.go
////

package main

import (
	"database/sql"
	"errors"
	"fmt"
	logger "log"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/akamensky/argparse"         // akin to Python argparse
	"github.com/bogem/id3v2/v2"             // id3v2 library
	mapset "github.com/deckarep/golang-set" // allows easy set functionality
	_ "github.com/mattn/go-sqlite3"         // sqlite3 driver that conforms to the built-in database/sql interface
)

// Convenience constants
const gopodder = "gopodder"
const confFile = gopodder + ".conf"
const dbFileName = gopodder + ".sqlite"
const alertsFileName = "alerts.log"
const confVarEnvName = "GOPODCONF"
const pathVarEnvName = "GOPODDIR"
const archivesVarEnvName = "GOPODDIR_ARCHIVES"
const sqlite3 = "sqlite3" // Used with sql.Open
const author = "author"
const category = "category"
const description = "description"
const language_ = "language"
const link = "link"
const title = "title"
const feedURL = "feed_url"
const episode = "episode"
const file = "file"
const format = "format"
const enclosureLength = "enclosure_length"
const guid = "guid"
const published = "published"
const updated = "updated"
const mp3 = "mp3"
const eyeD3 = "eyeD3"

// feedParseWorkers bounds how many RSS feeds parseThem fetches concurrently.
// Feed fetching is network-bound and is by far the dominant cost of a run, so
// this is the main lever on total runtime. Database writes remain fully
// serialized regardless of this value: a single consumer drains the results.
const feedParseWorkers = 10

// These globals will be set in init()
// Log
var log *logger.Logger

// This will be starting timestamp
var ts string

// These will be set to cwd if not explicitly set
var confFilePathDefault string
var podcastsDirDefault string

// Verbosity. TODO: this should use the logger and loglevels
var verbose bool = false

// Current working directory so we don't have to call it more than once
var cwd string

// M is an alias for map[string]interface{} for convenience
type M map[string]interface{}

// readConfig is a function which reads the configuration file and return slices with URLs for RSS files
func readConfig(confFilePath string) ([]string, error) {
	/*
		Our config file is expected to literally just be a list of URLs of RSS files, separated by newlines e.g:

		https://example.com/podcasts/all_pods.rss
		https://poddist.com/789759379342749/podcasts.rss

		Lines starting with # are treated as comments and ignored
	*/

	content, err := os.ReadFile(confFilePath)
	validated := []string{}

	if !errors.Is(err, os.ErrNotExist) {
		log.Println("Configuration file at " + confFilePath + " exists")
	}

	if err != nil {
		return nil, err
	}

	s := strings.Split(string(content), "\n")

	// Want to look through the slices and only keep those that have http in them,
	// ignoring comment lines starting with #
	for i := range s {
		if confURLLine(s[i]) {
			validated = append(validated, s[i])
		}
	}

	if verbose {
		fmt.Printf("Feed URLs from config file %s:\n%s\n", confFilePath, strings.Join(validated, "\n"))
	}
	log.Printf("%d valid URLs\n", len(validated))

	return validated, nil
}

// confCommentLine reports whether a config file line is a comment
func confCommentLine(line string) bool {
	return strings.HasPrefix(strings.TrimSpace(line), "#")
}

// confURLLine reports whether a config file line is a feed URL, using the
// same test as readConfig
func confURLLine(line string) bool {
	return !confCommentLine(line) && strings.Contains(line, "http")
}

// annotateConfLines rebuilds config file lines so that each URL with an entry
// in titles has a "# <title>" comment directly above it. Existing lines are
// never modified or removed: the title comment is inserted between any
// existing comment and the URL, and skipped if it is already the line
// directly above. URLs not in titles, and all other lines, are preserved
// verbatim.
func annotateConfLines(lines []string, titles map[string]string) []string {
	out := make([]string, 0, len(lines)+len(titles))
	for _, line := range lines {
		if confURLLine(line) {
			if t, ok := titles[strings.TrimSpace(line)]; ok {
				comment := "# " + t
				if n := len(out); n == 0 || strings.TrimSpace(out[n-1]) != comment {
					out = append(out, comment)
				}
			}
		}
		out = append(out, line)
	}
	return out
}

// annotateConf rewrites the config file so each feed URL has a comment line
// directly above it with the podcast's title, e.g.:
//
//	# In Our Time
//	https://podcasts.files.bbci.co.uk/b006qykl.rss
//
// Titles are resolved from the db where possible (podcasts.url is backfilled
// on each parse run); only URLs the db doesn't know are fetched, with a
// bounded worker pool as in parseThem. URLs whose title can't be resolved are
// left untouched.
func annotateConf(confFileDir string) {
	confPath := confFileDir + "/" + confFile
	content, err := os.ReadFile(confPath)
	checkErr(err)

	lines := strings.Split(string(content), "\n")

	var urls []string
	for _, line := range lines {
		if confURLLine(line) {
			urls = append(urls, strings.TrimSpace(line))
		}
	}

	if len(urls) == 0 {
		log.Println("No feed URLs found in " + confPath)
		return
	}

	titles := podcastTitlesByURL()
	var toFetch []string
	for _, url := range urls {
		if _, ok := titles[url]; !ok {
			toFetch = append(toFetch, url)
		}
	}
	log.Printf("%d of %d feed URL(s) known to the db; fetching %d", len(urls)-len(toFetch), len(urls), len(toFetch))

	if len(toFetch) > 0 {
		type titleResult struct {
			url   string
			title string
			err   error
		}

		jobs := make(chan string)
		results := make(chan titleResult)

		workers := feedParseWorkers
		if len(toFetch) < workers {
			workers = len(toFetch)
		}

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for url := range jobs {
					podcast, _, parseErr := parseFeed(url)
					if parseErr != nil {
						results <- titleResult{url, "", parseErr}
						continue
					}
					results <- titleResult{url, podcast[title], nil}
				}
			}()
		}

		go func() {
			for _, url := range toFetch {
				jobs <- url
			}
			close(jobs)
			wg.Wait()
			close(results)
		}()

		for r := range results {
			if r.err != nil {
				log.Printf("Not annotating %s: %s", r.url, r.err)
				continue
			}
			if r.title == "" {
				log.Printf("Not annotating %s: feed has no title", r.url)
				continue
			}
			titles[r.url] = r.title
		}
	}

	out := annotateConfLines(lines, titles)

	// Write to a temp file alongside and rename, so a failure mid-write
	// can't truncate the config
	tmpPath := confPath + ".tmp"
	checkErr(os.WriteFile(tmpPath, []byte(strings.Join(out, "\n")), 0644))
	checkErr(os.Rename(tmpPath, confPath))

	// titles may hold db entries for URLs not in the config file, so count
	// the config file's URLs that resolved
	annotated := 0
	for _, url := range urls {
		if _, ok := titles[url]; ok {
			annotated++
		}
	}
	log.Printf("Annotated %d of %d feed URL(s) in %s", annotated, len(urls), confPath)
}

// hashFromFilename returns the hash and transformed title parts from the filename.
// Example filename: "My_Podcast-2024-01-02-Episode_Title-abc123def.mp3"
func hashFromFilename(filename string) (string, string, error) {
	parsedA := strings.ReplaceAll(filename, ".", "-")
	parsedB := strings.Split(parsedA, "-")
	nParsedB := len(parsedB)
	if nParsedB < 3 {
		return "", "", fmt.Errorf("unexpected filename format (need at least 3 dash-separated parts): %s", filename)
	}
	hash := parsedB[nParsedB-2 : nParsedB-1][0]
	transformedTitle := parsedB[nParsedB-3 : nParsedB-2][0]
	return hash, transformedTitle, nil
}

// nameMinusHash strips the trailing -<hash>.mp3 from a podcast filename,
// returning the Podcast-YYYY-MM-DD-Title prefix that identifies an episode
// regardless of which hash scheme (file-URL era or episode) named the file.
func nameMinusHash(filename string) (string, bool) {
	base := strings.TrimSuffix(filename, "."+mp3)
	if base == filename {
		return "", false
	}
	i := strings.LastIndex(base, "-")
	if i <= 0 {
		return "", false
	}
	return base[:i], true
}

// fetchHaveNamesMinusHash unions the name-minus-hash prefixes of every podcast
// file visible on the scan paths or registered in archived_episodes. Episode
// hashes changed schemes over time (md5 of a long-rotated file URL vs md5 of
// titles), so the prefix is the only stable identity a twin under an old hash
// shares with the canonical filename. Prefix equality includes podcast and
// publication date, so the digit-stripping in titleTransformation cannot
// conflate e.g. "Part 1"/"Part 2" episodes published on different days.
func fetchHaveNamesMinusHash(scanPaths []string) mapset.Set {
	out := mapset.NewSet()
	add := func(name string) {
		if nmh, ok := nameMinusHash(name); ok {
			out.Add(nmh)
		}
	}
	for _, path := range scanPaths {
		names, err := archiveCandidatesInDir(path)
		checkErr(err)
		for _, name := range names {
			add(name)
		}
	}
	for _, name := range fetchArchivedBasenames() {
		add(name)
	}
	return out
}

// sensibleFilesInDir returns a set of filenames that we identify as podcasts
// Assumes .mp3 only
func sensibleFilesInDir(path string) mapset.Set {
	filenamesSet := mapset.NewSet()

	files, err := os.ReadDir(path)
	checkErr(err)

	// Put all the filenames into a set
	for _, file := range files {
		filename := file.Name()
		if filename[:2] != "._" {
			// Count the number of '-' occurrences because if not (5 and filename contains mp3) then not a well formed filename
			if strings.Count(filename, "-") == 5 && strings.Contains(filename, mp3) {
				filenamesSet.Add(filename)
			}
		}
	}

	return filenamesSet
}

// scanLocalPodFiles scans the filesystem for podcast files across one or more
// directories, returning unioned sets/maps of their hashes and titles. The
// first path is treated as the primary podcasts dir; any extras are typically
// archive scan paths from $GOPODDIR_ARCHIVES. If any path cannot be read, this
// panics via checkErr — abort loud rather than silently regenerate the
// download script.
func scanLocalPodFiles(paths []string) (hashSet, filenamesSet, ttsInFileNames mapset.Set, hashesToTT, ttToHashes map[string]string) {
	hashSet = mapset.NewSet()
	filenamesSet = mapset.NewSet()
	ttsInFileNames = mapset.NewSet()
	hashesToTT = make(map[string]string)
	ttToHashes = make(map[string]string)

	for _, path := range paths {
		files, err := os.ReadDir(path)
		checkErr(err)

		for _, file := range files {
			filename := file.Name()
			if len(filename) < 2 || filename[:2] == "._" {
				continue
			}
			if strings.Count(filename, "-") == 5 && strings.Contains(filename, mp3) {
				hash, transformedTitle, err := hashFromFilename(filename)
				if err != nil {
					log.Printf("skipping file %s: %v", filename, err)
					continue
				}
				hashSet.Add(hash)
				filenamesSet.Add(filename)
				hashesToTT[hash] = transformedTitle
				ttToHashes[transformedTitle] = hash
				ttsInFileNames.Add(transformedTitle)
			}
		}
	}
	return
}

// fetchDbEpisodeHashes queries the database for episode hashes and returns sets/maps for comparison.
func fetchDbEpisodeHashes(dbFile string) (dbHashSet, transformedTitlesSet mapset.Set, hashesToEpInfo, ttToHashes, hashesToTT map[string]string) {
	dbHashSet = mapset.NewSet()
	transformedTitlesSet = mapset.NewSet()
	hashesToEpInfo = make(map[string]string)
	ttToHashes = make(map[string]string)
	hashesToTT = make(map[string]string)

	db, err := openDB(dbFile)
	checkErr(err)

	if err == nil {
		defer db.Close()
	}

	query := `SELECT podcast_title, title, podcastname_episodename_hash FROM episodes WHERE file IS NOT NULL AND file !='';`
	rows, err := db.Query(query)
	checkErr(err)

	for rows.Next() {
		var podcastTitle, title, episodeHash string
		err = rows.Scan(&podcastTitle, &title, &episodeHash)
		checkErr(err)

		transformedTitle := titleTransformation(title)
		transformedTitlesSet.Add(transformedTitle)
		ttToHashes[transformedTitle] = episodeHash
		hashesToTT[episodeHash] = transformedTitle

		dbHashSet.Add(episodeHash)
		hashesToEpInfo[episodeHash] = fmt.Sprintf("%s: %s", podcastTitle, title)
	}
	return
}

// fetchLegacyURLHashMap returns a map from file_url_hash to
// podcastname_episodename_hash for every episode in the db. Files downloaded
// under the legacy filename scheme carry the file-URL hash in their name, so
// this map lets us recognise them as already-downloaded episodes.
func fetchLegacyURLHashMap(dbFile string) map[string]string {
	urlHashToEpisodeHash := make(map[string]string)

	db, err := openDB(dbFile)
	checkErr(err)

	if err == nil {
		defer db.Close()
	}

	query := `SELECT file_url_hash, podcastname_episodename_hash FROM episodes WHERE file_url_hash IS NOT NULL AND file_url_hash != '';`
	rows, err := db.Query(query)
	checkErr(err)

	for rows.Next() {
		var urlHash, episodeHash string
		err = rows.Scan(&urlHash, &episodeHash)
		checkErr(err)
		urlHashToEpisodeHash[urlHash] = episodeHash
	}
	return urlHashToEpisodeHash
}

// addEpisodeHashesForLegacyFiles adds the corresponding episode hash for any
// member of hashes that is actually a legacy file-URL hash, so that files
// named under the legacy scheme count as having their episode present.
func addEpisodeHashesForLegacyFiles(hashes mapset.Set, urlHashToEpisodeHash map[string]string) {
	for _, v := range hashes.ToSlice() {
		if episodeHash, ok := urlHashToEpisodeHash[fmt.Sprintf("%v", v)]; ok {
			hashes.Add(episodeHash)
		}
	}
}

// matchByTransformedTitle removes hashes from candidates where the transformed title
// matches an existing filename via substring search.
func matchByTransformedTitle(candidates mapset.Set, ttToHashes map[string]string, filenamesSlice []interface{}, ttsInFileNames mapset.Set) {
	candidateSlice := candidates.ToSlice()

	// Substring match: if a DB title appears in any local filename, remove its hash
	for _, v := range candidateSlice {
		hashStr := fmt.Sprintf("%v", v)
		ttOfInterest := ttToHashes[hashStr]
		if ttOfInterest == "" {
			continue
		}
		for _, v_fn := range filenamesSlice {
			filename := fmt.Sprintf("%v", v_fn)
			if len(ttOfInterest) == 0 || strings.Contains(filename, ttOfInterest) {
				candidates.Remove(v)
				break
			}
		}
	}

	// Backwards compatibility pass: remove by exact transformed-title match
	candidateSlice = candidates.ToSlice()
	for _, v := range candidateSlice {
		hashStr := fmt.Sprintf("%v", v)
		ttOfInterest := ttToHashes[hashStr]
		if ttsInFileNames.Contains(ttOfInterest) {
			candidates.Remove(v)
		}
	}
}

// seeWhatPodsWeAlreadyHave will check the db against files we already have.
// scanPaths is the list of directories to scan: typically [podcastsDir] plus
// any extras from $GOPODDIR_ARCHIVES. Hashes registered in archived_episodes
// (see Option B / --register-archive) are also treated as "already have".
func seeWhatPodsWeAlreadyHave(dbFile string, scanPaths []string) mapset.Set {
	// Scan local files (across primary + archive scan paths)
	fileHashSet, filenamesSet, ttsInFileNames, localHashesToTT, localTTToHashes := scanLocalPodFiles(scanPaths)
	filenamesSlice := filenamesSet.ToSlice()

	// DB-backed archive registry: hashes here count as "already have" even if
	// the corresponding file isn't visible on any current scan path.
	archivedHashSet := fetchArchivedHashes()

	// Fetch DB episode hashes
	dbHashSet, _, hashesToEpInfo, dbTTToHashes, dbHashesToTT := fetchDbEpisodeHashes(dbFile)

	// Files downloaded before the episode-hash filename scheme are named with
	// the md5 of the file URL instead. Translate any such hash (on disk or in
	// the archive registry) to its episode hash so those episodes count as
	// already downloaded rather than being fetched again.
	urlHashToEpisodeHash := fetchLegacyURLHashMap(dbFile)
	addEpisodeHashesForLegacyFiles(fileHashSet, urlHashToEpisodeHash)
	addEpisodeHashesForLegacyFiles(archivedHashSet, urlHashToEpisodeHash)

	// Merge maps: DB entries take priority for tt<->hash mappings used in matching
	for tt, hash := range localTTToHashes {
		if _, exists := dbTTToHashes[tt]; !exists {
			dbTTToHashes[tt] = hash
		}
	}
	for hash, tt := range localHashesToTT {
		if _, exists := dbHashesToTT[hash]; !exists {
			dbHashesToTT[hash] = tt
		}
	}

	fmt.Printf(
		"\n%d db hashes %d filename hashes %d archived hashes %d map between the two\n",
		dbHashSet.Cardinality(),
		fileHashSet.Cardinality(),
		archivedHashSet.Cardinality(),
		len(hashesToEpInfo),
	)

	// Whatever is in the db that we do not have on disk and is not registered as archived
	haveHashSet := fileHashSet.Union(archivedHashSet)
	inDbNotInFileSet := dbHashSet.Difference(haveHashSet)
	fmt.Printf("\n%d in db and not on disk or registered as archived\n\n", inDbNotInFileSet.Cardinality())

	// Backwards-compatibility fallback: only use title matching if there are
	// local new-scheme files but none of them matched a db hash.
	if fileHashSet.Cardinality() > 0 && inDbNotInFileSet.Cardinality() == dbHashSet.Cardinality() {
		matchByTransformedTitle(inDbNotInFileSet, dbHashesToTT, filenamesSlice, ttsInFileNames)
	}

	inDbNotInFileSlice := inDbNotInFileSet.ToSlice()
	nInDbNotInFileSlice := len(inDbNotInFileSlice)

	if nInDbNotInFileSlice > 0 {
		fmt.Printf("%d podcasts are in the feeds which have not been downloaded after fn title scan; being:\n", nInDbNotInFileSlice)
	} else {
		fmt.Printf("%d podcasts are in the feeds which have not been downloaded after fn title scan\n", nInDbNotInFileSlice)
	}

	counter := 0
	for _, v := range inDbNotInFileSlice {
		hash := fmt.Sprintf("%v", v)
		title := hashesToEpInfo[hash]
		tTitle := dbHashesToTT[hash]

		fmt.Printf("%s (%s) (db hash %s)\n", title, tTitle, hash)

		counter += 1
		if counter > 5 {
			fmt.Printf("And many more ...\n\n")
			break
		}
	}

	// Return the pod episodes we want to download
	return inDbNotInFileSet
}

// planDownloads determines which episodes from the db need to be downloaded,
// applying the archive registry, rotated-URL twin backstop, retitle skip rules
// (skip.go), and the repeated-failure give-up rule (download_failures).
func planDownloads(scanPaths []string) []plannedDownload {
	hashes := seeWhatPodsWeAlreadyHave(dbFileName, scanPaths)

	log.Println("Pods for download are")

	// Some entries have no associated file
	// e.g. RSS feed for Risky Talk podcast includes transcripts where the file tag is empty

	// The ifnull takes first_seen if published is null
	// this sensibly handles the case where the published tag is not provided in the feed
	query := `SELECT podcast_title, IFNULL(published, first_seen), title, podcastname_episodename_hash, file_url_hash, file, IFNULL(guid, ''), IFNULL(first_seen, ''), IFNULL(last_seen, '') FROM episodes WHERE file != '' AND file IS NOT NULL;`

	db, err := openDB(dbFileName)
	checkErr(err)

	if err == nil {
		defer db.Close()
	}

	rows, err := db.Query(query)
	checkErr(err)
	defer rows.Close()

	// Twin backstop: episodes whose only surviving copy sits under an old
	// hash (a rotated file URL, or a keeper the dedup script left legacy-
	// named) share their Podcast-date-Title prefix with the canonical
	// filename even though no hash matches. Without this, such episodes are
	// re-downloaded en masse — see the 2026-03-15 and 2026-07-05 incidents.
	//
	// The prefix is only trustworthy when a single episode owns it.
	// titleTransformation strips digits, so "Part 1"/"Part 2" published the
	// same day collapse to one prefix ("The Deobandis" case); skipping on an
	// ambiguous prefix would silently never download one of the parts. Two
	// passes: first count distinct episodes per prefix, then skip only on
	// prefixes with exactly one owner.
	haveNamesMinusHash := fetchHaveNamesMinusHash(scanPaths)
	failures := fetchDownloadFailures(dbFileName)

	type episodeRow struct {
		podcastTitle, published, title, episodeHash, file string
		guid, firstSeen, lastSeen                         string
	}
	episodeRows := make([]episodeRow, 0)
	prefixOwners := make(map[string]map[string]bool)

	for rows.Next() {
		// Data from db
		var podcastTitle, published, title, podcastNameEpisodenameHash, fileUrlHash, file string
		var guid, firstSeen, lastSeen string
		err = rows.Scan(&podcastTitle, &published, &title, &podcastNameEpisodenameHash, &fileUrlHash, &file, &guid, &firstSeen, &lastSeen)
		checkErr(err)
		_ = fileUrlHash

		episodeRows = append(episodeRows, episodeRow{podcastTitle, published, title, podcastNameEpisodenameHash, file, guid, firstSeen, lastSeen})

		canonical := buildNonInteractiveFilename(podcastTitle, title, published, podcastNameEpisodenameHash)
		if nmh, ok := nameMinusHash(canonical); ok {
			if prefixOwners[nmh] == nil {
				prefixOwners[nmh] = make(map[string]bool)
			}
			prefixOwners[nmh][podcastNameEpisodenameHash] = true
		}
	}

	// Retitle backstop: podcasts that republish an episode under a new title
	// (The Knowledge Project, chronically) give it a new episode hash, so the
	// prefix check above can't see the copy already on disk. The feed guid is
	// stable across retitles, so a same-(podcast, guid) sibling that already
	// has a file marks this row as a duplicate; a guarded same-date title
	// overlap catches guid-rotating feeds. Decisions are recorded in the
	// skipped_episodes table for auditing — see skip.go.
	skipCands := make([]downloadCandidate, 0, len(episodeRows))
	for _, row := range episodeRows {
		skipCands = append(skipCands, downloadCandidate{
			podcastTitle: row.podcastTitle,
			published:    row.published,
			title:        row.title,
			episodeHash:  row.episodeHash,
			guid:         row.guid,
			firstSeen:    row.firstSeen,
			lastSeen:     row.lastSeen,
			have:         !hashes.Contains(row.episodeHash),
		})
	}
	retitleSkips := planDownloadSkips(skipCands)
	skipRecords := make([]skippedEpisodeRecord, 0)

	plan := make([]plannedDownload, 0)
	twinsSkipped := 0
	retitlesSkipped := 0
	failuresSkipped := 0
	for _, row := range episodeRows {
		if hashes.Contains(row.episodeHash) {
			newFilename := buildNonInteractiveFilename(row.podcastTitle, row.title, row.published, row.episodeHash)
			if nmh, ok := nameMinusHash(newFilename); ok && haveNamesMinusHash.Contains(nmh) && len(prefixOwners[nmh]) == 1 {
				log.Printf("skipping %s: already have a copy under another hash", newFilename)
				twinsSkipped++
				continue
			}
			if s, ok := retitleSkips[row.episodeHash]; ok {
				log.Printf("skipping %s: %s (%q)", newFilename, s.reason, s.matchedTitle)
				retitlesSkipped++
				skipRecords = append(skipRecords, skippedEpisodeRecord{
					episodeHash:  row.episodeHash,
					podcastTitle: row.podcastTitle,
					title:        row.title,
					guid:         row.guid,
					matchedHash:  s.matchedHash,
					matchedTitle: s.matchedTitle,
					reason:       s.reason,
				})
				continue
			}
			curURLHash := md5Hex(row.file)
			if f, ok := failures[row.episodeHash]; ok && f.attempts >= downloadMaxFailures && f.fileURLHash == curURLHash {
				if verbose {
					log.Printf("skipping %s: gave up after %d failures on current URL (%s)", newFilename, f.attempts, f.lastError)
				}
				failuresSkipped++
				continue
			}
			plan = append(plan, plannedDownload{
				episodeHash: row.episodeHash,
				filename:    newFilename,
				url:         row.file,
				urlHash:     curURLHash,
				podcast:     row.podcastTitle,
				title:       row.title,
			})
		}
	}

	if twinsSkipped > 0 {
		log.Printf("skipped %d episode(s) already present under another hash", twinsSkipped)
	}
	if retitlesSkipped > 0 {
		log.Printf("skipped %d episode(s) as retitle duplicates (recorded in skipped_episodes)", retitlesSkipped)
	}
	if failuresSkipped > 0 {
		log.Printf("skipped %d episode(s) after %d+ definite download failures on current URL (recorded in download_failures)", failuresSkipped, downloadMaxFailures)
	}
	if err := recordSkippedEpisodes(skipRecords); err != nil {
		log.Printf("warning: could not record skipped episodes: %v", err)
	}

	return plan
}

// writeDownloadScript prints the planned filenames and writes download_pods.sh
// for reference, with shell-escaped quotes. Returns true if there is at least
// one episode in plan.
func writeDownloadScript(podcastsDir string, plan []plannedDownload) bool {
	filenames := make([]string, 0, len(plan))
	lines := make([]string, 0, len(plan))
	for _, item := range plan {
		filenames = append(filenames, item.filename)
		lines = append(lines, genScriptLine(item.url, item.filename))
	}

	// some output to keep user informed
	printSome(filenames)

	if len(lines) == 0 {
		fmt.Println("Nothing to add to the download script ...")
		return false
	}
	fmt.Println("Lines being added to script are ...")
	printSome(lines)

	filename := podcastsDir + "/download_pods.sh"
	linesJoined := strings.Join(lines, "\n")

	// Potential addition: permissions should probably be narrower
	err := os.WriteFile(filename, []byte(linesJoined), 0666)
	checkErr(err)

	log.Printf("Written script to %s", filename)
	return true
}

// generateDownloadList plans pending downloads and writes download_pods.sh for
// reference. Returns true if there are podcasts to download, false otherwise.
func generateDownloadList(podcastsDir string, scanPaths []string) bool {
	plan := planDownloads(scanPaths)
	return writeDownloadScript(podcastsDir, plan)
}

func buildNonInteractiveFilename(podcastTitle, episodeTitle, publishedOrFirstSeen, podcastHash string) string {
	shortDateA := []rune(publishedOrFirstSeen)
	shortDate := string(shortDateA[:10])
	return buildEpisodeFilenameWithHash(podcastTitle, episodeTitle, shortDate, podcastHash)
}

// stripTagsWithEyeD3 runs the eyeD3 command to strip tags from the mp3 file
func stripTagsWithEyeD3(filename string, pythonInterpreterPath string, eyeD3Path string) {
	// string with path to 'binary'
	t := eyeD3Path + "/" + eyeD3
	eyeD3Path = t

	fmt.Printf("Using: %s %s %s\n", pythonInterpreterPath, eyeD3Path, filename)

	fmt.Printf("Reading with %s:", eyeD3)
	cmd := exec.Command(pythonInterpreterPath, eyeD3Path, filename)
	cmd.Stdout = os.Stdout
	// eyeD3 writes informational messages (e.g. "No ID3 v1.x/v2.x tag found!")
	// to stderr; route them to stdout so they're captured when stdout is redirected
	cmd.Stderr = os.Stdout
	err := cmd.Run()
	checkErr(err)

	fmt.Printf("Removing tags with %s:", eyeD3)
	cmd = exec.Command(pythonInterpreterPath, eyeD3Path, "--remove-all", filename)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stdout
	err = cmd.Run()
	checkErr(err)
}

// tagSinglePod tags the file at filename with the title and album metadata.
// It returns an error rather than panicking so that one awkward file does not
// bring down a whole batch of tagging. Refuses files under minValidAudioBytes
// so failed-download stubs are never stamped with an ID3 header.
func tagSinglePod(filename string, title string, album string, pythonPath string, eyeD3Dir string) error {
	info, err := os.Stat(filename)
	if err != nil {
		return fmt.Errorf("could not stat %s: %w", filename, err)
	}
	if info.Size() < minValidAudioBytes {
		return fmt.Errorf("refusing to tag %s: file too small (%d bytes < %d)", filename, info.Size(), minValidAudioBytes)
	}

	// title tag is title
	// album is podcast title
	// genre is "Podcast"
	const genre = "Podcast"
	var parse bool = true

	tag, err := id3v2.Open(filename, id3v2.Options{Parse: parse})

	// if we fail to open we run eyeD3 to remove any tags and try again
	if err != nil {
		fmt.Printf("%s is a file where reading the tags has been problematic %s\n", filename, err)
		stripTagsWithEyeD3(filename, pythonPath, eyeD3Dir)
		parse = false
		tag, err = id3v2.Open(filename, id3v2.Options{Parse: parse})
		if err != nil {
			return fmt.Errorf("could not open %s to tag it: %w", filename, err)
		}
		defer tag.Close()
	} else {
		defer tag.Close()
	}

	// If we get to here then we're writing
	album = normalizeAlbumTag(album)
	asciiTitle := cleanText(title, len(title))
	asciiAlbum := cleanText(album, len(album))
	asciiGenre := cleanText(genre, len(genre))

	if parse {
		// If parsed then set only if not equal to what we would set them to
		if tag.Title() != asciiTitle {
			tag.SetTitle(asciiTitle)
		}
		if tag.Album() != asciiAlbum {
			tag.SetAlbum(asciiAlbum)
		}
		if tag.Genre() != asciiGenre {
			tag.SetGenre(asciiGenre)
		}
	} else {
		tag.SetTitle(asciiTitle)
		tag.SetAlbum(asciiAlbum)
		tag.SetGenre(asciiGenre)
	}

	// Want to mentioned that we tagged the files!
	comment := id3v2.CommentFrame{
		Encoding:    tag.DefaultEncoding(),
		Language:    "eng",
		Description: "Tagged by",
		Text:        gopodder,
	}
	tag.AddCommentFrame(comment)

	// Write tags
	err = tag.Save()

	if err != nil {
		return fmt.Errorf("could not write tags to %s (title %q, album %q, genre %q): %w", filename, asciiTitle, asciiAlbum, asciiGenre, err)
	}

	return nil
}

// tagThosePods tag all the podcasts
func tagThosePods(podcasts_dir string, pythonPath string, eyeD3Dir string) int {
	fmt.Printf("Note: will tag pods in current working directory %s\n", getCwd())

	filenames_set := mapset.NewSet()

	// Get the metadata for those files in the download table
	query := `
	SELECT
		filename,
		COALESCE(podcast_title, 'title missing') AS podcast_title,
		COALESCE(title, 'title missing') AS title,
		COALESCE(description, 'description missing') AS description
	FROM downloads AS d
	JOIN episodes AS e ON d.hash = e.podcastname_episodename_hash
	WHERE tagged_at IS null
	ORDER BY filename
	;
	`
	// Open db
	db, err := openDB(dbFileName)
	checkErr(err)
	if err == nil {
		defer db.Close()
	}

	rows, err := db.Query(query)
	checkErr(err)

	// Read the whole work list and close the cursor BEFORE tagging anything.
	// An open cursor holds a shared lock on the db, and a tagging pass over a
	// big batch runs for minutes; while it was held, any other gopodder
	// process (a cron run starting up, say) failed with "database is locked"
	// once its busy timeout ran out — the 2026-12-12 16:00 panic.
	type untaggedFile struct {
		filename      sql.NullString
		podcast_title string
		title         string
	}
	untagged := make([]untaggedFile, 0)
	for rows.Next() {
		var ns_filename, ns_podcast_title, ns_title, ns_description sql.NullString
		err = rows.Scan(&ns_filename, &ns_podcast_title, &ns_title, &ns_description)
		checkErr(err)
		untagged = append(untagged, untaggedFile{ns_filename, ns_podcast_title.String, ns_title.String})
	}
	checkErr(rows.Err())
	checkErr(rows.Close())

	// count tracks the number of files tagged
	var count int = 0
	for _, u := range untagged {
		filename := u.filename.String
		log.Printf("%s: %s / %s", filename, u.podcast_title, u.title)

		// Tag 'em; if one file can't be tagged, log it and carry on with the
		// rest. tagged_at is left null so it'll be retried next time around
		if err := tagSinglePod(filename, u.title, u.podcast_title, pythonPath, eyeD3Dir); err != nil {
			log.Printf("Skipping %s: %s", filename, err)
			continue
		}
		count += 1
		// Set of filenames we need to update in the db
		filenames_set.Add(u.filename)
	}

	log.Printf("Been through tagging on %d files", count)

	if count > 0 {
		// Timestamp the tagged_at column in the download table in a single
		// transaction with one prepared statement.
		tx, err := db.Begin()
		checkErr(err)
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()

		stmt, err := tx.Prepare(`
			UPDATE downloads SET tagged_at = ?
			WHERE filename = ?
			;`)
		checkErr(err)
		defer stmt.Close()

		for _, ind_filename := range filenames_set.ToSlice() {
			res, err := stmt.Exec(ts, ind_filename)
			checkErr(err)

			affected, err := res.RowsAffected()
			checkErr(err)

			if affected != 1 {
				log.Panic("More than one row affected which should not happen")
			}
		}

		checkErr(tx.Commit())
		committed = true

		// Done message
		if podcasts_dir != cwd {
			fmt.Printf("Now we are done with tagging you can move your podcasts from the current directory to your podcast directory with \nmv ./*%s %s\n", mp3, podcasts_dir)
		}
	}

	return count
}

// parseThem parses each of the feeds in the config file.
//
// Feeds are fetched concurrently by a bounded pool of workers because the work
// is network-bound and each URL is independent. Crucially, the results are
// consumed by this single goroutine, so every database write still happens one
// at a time, exactly as in the previous sequential version — SQLite is never
// touched by more than one goroutine. A single feed that fails to fetch or
// parse (network timeout, bad HTTP status, malformed XML) is logged and
// skipped rather than aborting the whole batch, so one flaky feed can't stop
// the rest from being downloaded. The "Parsing ..." log lines may interleave;
// the final DB state is independent of write order because every row is keyed
// by hash/title and every timestamp uses the single global ts.
func parseThem(conf_file_path string) {
	urls, err := readConfig(conf_file_path + "/" + confFile)
	checkErr(err)

	type feedResult struct {
		url      string
		podcast  map[string]string
		episodes []M
		err      error
	}

	jobs := make(chan string)
	results := make(chan feedResult)

	// Never spawn more workers than there are feeds.
	workers := feedParseWorkers
	if len(urls) < workers {
		workers = len(urls)
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for url := range jobs {
				podcast, episodes, parseErr := parseFeed(url)
				results <- feedResult{url, podcast, episodes, parseErr}
			}
		}()
	}

	// Hand out the work, then close results once every feed has been fetched.
	go func() {
		for _, url := range urls {
			jobs <- url
		}
		close(jobs)
		wg.Wait()
		close(results)
	}()

	// One shared DB handle for the whole parse. The consumer below is the only
	// writer, so cap the pool at a single connection (no SQLite lock contention)
	// and set a busy timeout via openDB.
	db, err := openDB(dbFileName)
	checkErr(err)
	defer db.Close()
	db.SetMaxOpenConns(1)

	// Single consumer => DB writes stay serialized, identical to before.
	for r := range results {
		// A single feed failing to fetch or parse — TLS/handshake timeout,
		// connection refused, DNS failure, a bad HTTP status, malformed XML —
		// must never abort the whole batch. (Previously checkErr panicked on
		// any error whose text didn't contain "http error", so one flaky feed
		// killed the entire run.) Log it and move on; the next run retries it.
		if r.err != nil {
			log.Printf("Skipping feed %s: %s", r.url, r.err)
			continue
		}
		// Record which config file URL produced this podcast (podcasts.url)
		r.podcast[feedURL] = r.url
		podEpisodesIntoDatabase(db, r.podcast, r.episodes)
	}
}

// init function is called automatically before main() in Go
// we use this to set up the logger and some globals
func init() {
	// logger
	log = logger.New(os.Stdout, os.Args[0]+" ", logger.LstdFlags|logger.Lshortfile)

	// this is our timestamp
	ts = time.Now().Format(time.RFC3339)

	// defaults for conf file and podcast dir
	cwd = getCwd()
	confFilePathDefault = cwd
	podcastsDirDefault = cwd

}

// cwdCheck stops me from running this in my gopodder repo
// TODO: this doesn't generalise
func cwdCheck(cwd string) {
	if cwd == "/home/mike/repos/gopodder" || cwd == "/usr/home/mike/repos/gopodder" {
		fmt.Println("Exiting as cwd is", cwd)
		os.Exit(1)
	}
}

// latestPodsFromDb lists the latest pods from the db
func latestPodsFromDb(path string) {
	// TODO: other places should also take into account the full path to the db
	// rather than assuming it will be in cwd/same place as the binary

	newDbFileName := path + "/" + dbFileName

	db, err := openDB(newDbFileName)
	checkErr(err)

	if err == nil {
		fmt.Printf("Connected to db %s\n", newDbFileName)
		defer db.Close()
	}

	query := `select
	  author,
	  title,
	  published,
	  podcast_title,
	  IFNULL(published, first_seen),
	  podcastname_episodename_hash,
	  file
	from episodes
	order by published desc
	limit 100;`

	rows, err := db.Query(query)
	checkErr(err)

	var count int
	var latest latestPodResult
	var tsStr string

	for rows.Next() {
		err = rows.Scan(
			&latest.author,
			&latest.title,
			&latest.published,
			&latest.podcast_title,
			&latest.dateForFilename,
			&latest.hash,
			&latest.file,
		)
		checkErr(err)
		count += 1

		if latest.published.Valid {
			tt, err := time.Parse(time.RFC3339, latest.published.String)
			checkErr(err)
			tsStr = tt.Format("2 January 2006 15:04 MST")
		} else {
			tsStr = "?"
		}

		fmt.Printf("%s / %s / %s / %s / %s\n",
			tsStr,
			nullStrToStr(latest.author),
			nullStrToStr(latest.podcast_title),
			nullStrToStr(latest.title),
			expectedFilenameForLatest(latest),
		)
	}
}

// expectedFilenameForLatest derives the filename gopodder would give this
// episode, matching what -s/--see writes to the download script. Episodes with
// no file (e.g. transcript-only entries) or no usable date can't be named, so
// we return "?" to stay consistent with nullStrToStr's convention.
func expectedFilenameForLatest(latest latestPodResult) string {
	if !latest.file.Valid || strings.TrimSpace(latest.file.String) == "" {
		return "?"
	}
	if !latest.dateForFilename.Valid || len([]rune(latest.dateForFilename.String)) < 10 {
		return "?"
	}
	return buildNonInteractiveFilename(
		nullStrToStr(latest.podcast_title),
		nullStrToStr(latest.title),
		latest.dateForFilename.String,
		latest.hash.String,
	)
}

// buildScanPaths returns the deduplicated list of directories that
// scanLocalPodFiles should consult: the primary podcasts dir first, followed
// by any extras from $GOPODDIR_ARCHIVES (PathListSeparator-separated). The
// primary dir is always included. Empty entries are skipped.
func buildScanPaths(podcastsDir, archivesEnv string) []string {
	paths := []string{podcastsDir}
	if strings.TrimSpace(archivesEnv) == "" {
		return paths
	}
	seen := map[string]bool{podcastsDir: true}
	for _, p := range strings.Split(archivesEnv, string(os.PathListSeparator)) {
		p = strings.TrimSpace(p)
		if p == "" || seen[p] {
			continue
		}
		seen[p] = true
		paths = append(paths, p)
	}
	return paths
}

func main() {
	// Get conf file path from env
	confFilePath, confVarIsSet := os.LookupEnv(confVarEnvName)
	podcastsDir, pathVarIsSet := os.LookupEnv(pathVarEnvName)
	archivesEnv, archivesVarIsSet := os.LookupEnv(archivesVarEnvName)

	// Use default if not set
	// we let the user know a bit further down
	if !confVarIsSet {
		confFilePath = confFilePathDefault
	}

	if !pathVarIsSet {
		podcastsDir = podcastsDirDefault
	}

	// Parse command line arguments

	// TODO: we should check for eyeD3 and wget availability
	// and update our help output accordingly
	// This is our help message with %s placeholders
	helpMessage := `
Incrementally download and tag podcasts. Requires wget and eyeD3

Typical use:
	-p to parse
	-s to write script
	-d to download into current working dir (%s)
	-u to update db for downloads
	-t to tag

	-a will do each of the above in order

	Utility:
	-l will list the (up to) 100 latest podcasts from the db
	-i will launch interactive mode
	--annotate-conf will insert a "# <podcast title>" comment above each URL
	                in the config file (titles come from the db where known,
	                otherwise the feed is fetched; existing comments are
	                never modified)

	Archiving (off-load older pods to another volume):
	--register-archive <dir>    Mark files in <dir> as archived; -s will not
	                            queue them for re-download even if <dir> is
	                            unmounted later.
	--unregister-archive <dir>  Inverse, e.g. when moving files back.
	--reconcile-archive         Drop registrations whose path no longer exists.
	$GOPODDIR_ARCHIVES          Colon-separated extra dirs to scan for already-
	                            downloaded files (mounted alternative to the
	                            registry above).

	Deduplication (same episode under different filename hashes):
	--dedup-twins               Dry run: plan removal of duplicate copies
	                            across the podcasts dir and archive scan
	                            paths, keeping one copy per episode under
	                            its canonical episode-hash filename.
	--dedup-twins-delete        Apply the plan, maintaining the downloads
	                            and archived_episodes tables as it goes.
	--prune-stale-episodes      Dry run: list stale fileless episodes rows
	                            (retitle debris) that would re-queue deleted
	                            twin variants for download.
	--prune-stale-episodes-delete  Apply it.
	--dedup-retitles            Dry run: plan merging duplicates split across
	                            a podcast RENAME (old vs new podcast title),
	                            which the twin pass cannot see.
	--dedup-retitles-delete     Apply it.
	--dedup-guid                Dry run: plan merging duplicate copies of
	                            EPISODES a feed retitled (same guid, new
	                            episode hash), which changes the filename
	                            prefix and so hides them from the twin pass.
	--dedup-guid-delete         Apply it.
	--prune-stubs               Dry run: classify <4 KB failed-download stubs
	                            in the primary podcasts dir into sibling-
	                            backed (A), live-feed (B), and gone (C).
	--prune-stubs-delete        Apply it (deletes A/B stubs; tries C once
	                            and retires definite refusals).

Note:
	Will look in %s for configuration file (set $GOPODCONF to change);
	will save pods into %s; and
	you then mv into %s (set $GOPODDIR to change) (if different folder) once done
	`
	// Suggest -h for usage info if no args
	if len(os.Args) == 1 {
		fmt.Println(os.Args[0] + " -h\nfor usage info")
	}

	// Create new parser object
	parser := argparse.NewParser(os.Args[0], fmt.Sprintf(helpMessage, cwd, confFilePath, cwd, podcastsDir))

	// Create flag(s)
	parseOptPtr := parser.Flag("p", "parse", &argparse.Options{Required: false, Help: "Parse podcast feeds"})
	seeOptPtr := parser.Flag("s", "see", &argparse.Options{Required: false, Help: "See what pods we already have and write script"})
	downloadPods := parser.Flag("d", "download", &argparse.Options{Required: false, Help: "Download pending pods into current working dir"})
	postDlUpdate := parser.Flag("u", "update", &argparse.Options{Required: false, Help: "Update db for what we have downloaded"})
	tagPods := parser.Flag("t", "tag", &argparse.Options{Required: false, Help: "Tag freshly downloaded pods"})
	doAll := parser.Flag("a", "all", &argparse.Options{Required: false, Help: "Same as -psdut"})
	verboseOpt := parser.Flag("v", "verbose", &argparse.Options{Required: false, Help: "Verbose"})
	listLatestPods := parser.Flag("l", "list", &argparse.Options{Required: false, Help: "List latest pods"})
	interactiveMode := parser.Flag("i", "interactive", &argparse.Options{Required: false, Help: "Interactive episode picker"})

	registerArchiveOpt := parser.String("", "register-archive", &argparse.Options{Required: false, Help: "Register podcast files in <dir> as archived (won't be re-downloaded even if dir is unmounted)"})
	unregisterArchiveOpt := parser.String("", "unregister-archive", &argparse.Options{Required: false, Help: "Remove archive registrations matching files currently in <dir>"})
	reconcileArchiveOpt := parser.Flag("", "reconcile-archive", &argparse.Options{Required: false, Help: "Drop archive registrations whose archived path no longer resolves on disk"})
	dedupTwinsOpt := parser.Flag("", "dedup-twins", &argparse.Options{Required: false, Help: "Dry run: plan removal of duplicate copies of episodes across podcasts dir and archive scan paths"})
	dedupTwinsDeleteOpt := parser.Flag("", "dedup-twins-delete", &argparse.Options{Required: false, Help: "Apply the --dedup-twins plan (deletes files; updates downloads and archived_episodes)"})
	pruneStaleOpt := parser.Flag("", "prune-stale-episodes", &argparse.Options{Required: false, Help: "Dry run: list stale fileless episodes rows that would re-queue deleted twin variants for download"})
	pruneStaleDeleteOpt := parser.Flag("", "prune-stale-episodes-delete", &argparse.Options{Required: false, Help: "Apply the --prune-stale-episodes plan (deletes episodes rows)"})
	dedupRetitlesOpt := parser.Flag("", "dedup-retitles", &argparse.Options{Required: false, Help: "Dry run: plan merging duplicate copies split across a podcast rename (old vs new podcast title prefixes)"})
	dedupRetitlesDeleteOpt := parser.Flag("", "dedup-retitles-delete", &argparse.Options{Required: false, Help: "Apply the --dedup-retitles plan"})
	dedupGuidOpt := parser.Flag("", "dedup-guid", &argparse.Options{Required: false, Help: "Dry run: plan merging duplicate copies of episodes a feed retitled (same guid, different episode hash)"})
	dedupGuidDeleteOpt := parser.Flag("", "dedup-guid-delete", &argparse.Options{Required: false, Help: "Apply the --dedup-guid plan"})
	pruneStubsOpt := parser.Flag("", "prune-stubs", &argparse.Options{Required: false, Help: "Dry run: classify <4 KB failed-download stubs in primary podcasts dir"})
	pruneStubsDeleteOpt := parser.Flag("", "prune-stubs-delete", &argparse.Options{Required: false, Help: "Apply the --prune-stubs plan"})
	annotateConfOpt := parser.Flag("", "annotate-conf", &argparse.Options{Required: false, Help: "Insert or update a comment line above each URL in the config file with the podcast's title"})

	// Parser for shell args
	err := parser.Parse(os.Args)

	// Set global if verbose flag set
	if *verboseOpt {
		verbose = true
	}

	// In case of error print error and print usage
	// this can also be done by passing -h or --help flags
	if err != nil {
		fmt.Print(parser.Usage(err))
	}

	if parseOptPtr == nil || seeOptPtr == nil {
		log.Panic("Some issue with argparse")
	}

	// Given we know we have gone past the help message now let's
	// warn people if we are using defaults
	tmp_fmt := "%s is not set; using default, value is %s\n"
	if !confVarIsSet {
		log.Printf(tmp_fmt, confVarEnvName, confFilePath)
	}

	if !pathVarIsSet {
		log.Printf(tmp_fmt, pathVarEnvName, podcastsDir)
	}

	// Build the list of directories to scan when deciding what's already
	// downloaded: primary dir first, then any extras from GOPODDIR_ARCHIVES.
	scanPaths := buildScanPaths(podcastsDir, archivesEnv)
	if archivesVarIsSet && len(scanPaths) > 1 {
		log.Printf("%s adds %d archive scan path(s): %s", archivesVarEnvName, len(scanPaths)-1, strings.Join(scanPaths[1:], ", "))
	}

	// Check we have dependencies and get python path
	haveDependancies, pythonPath, eyeD3Dir := checkDependencies(verbose)

	log.Printf("Have dependencies: %t", haveDependancies)
	log.Printf("python path is %s", pythonPath)
	log.Printf("eyeD3 folder is %s", eyeD3Dir)

	// If we don't have dependencies then we exit
	if !haveDependancies {
		log.Panic("Exiting as we do not have dependancies")
	}

	// First let's get the tables ready to go and create them if not
	createTablesIfNotExist()

	// Archive-registry commands are independent of the parse/download pipeline.
	// Each one runs and exits — chaining with -p/-s/-d/-u/-t isn't supported.
	if r := strings.TrimSpace(*registerArchiveOpt); r != "" {
		n, err := registerArchiveDir(r)
		checkErr(err)
		log.Printf("registered %d archived episode(s) from %s", n, r)
		return
	}
	if u := strings.TrimSpace(*unregisterArchiveOpt); u != "" {
		n, err := unregisterArchiveDir(u)
		checkErr(err)
		log.Printf("unregistered %d archived episode(s) matching %s", n, u)
		return
	}
	if *reconcileArchiveOpt {
		n, err := reconcileArchiveRegistry()
		checkErr(err)
		log.Printf("removed %d stale archive registration(s)", n)
		return
	}
	if *dedupTwinsOpt || *dedupTwinsDeleteOpt {
		checkErr(runDedupTwins(scanPaths, *dedupTwinsDeleteOpt))
		return
	}
	if *pruneStaleOpt || *pruneStaleDeleteOpt {
		checkErr(pruneStaleEpisodes(scanPaths, *pruneStaleDeleteOpt))
		return
	}
	if *dedupRetitlesOpt || *dedupRetitlesDeleteOpt {
		checkErr(runDedupRetitles(scanPaths, *dedupRetitlesDeleteOpt))
		return
	}
	if *dedupGuidOpt || *dedupGuidDeleteOpt {
		checkErr(runDedupGuid(scanPaths, *dedupGuidDeleteOpt))
		return
	}
	if *pruneStubsOpt || *pruneStubsDeleteOpt {
		checkErr(runPruneStubs(scanPaths, *pruneStubsDeleteOpt))
		return
	}
	if *annotateConfOpt {
		annotateConf(confFilePath)
		return
	}

	// Interactive mode is exclusive from the parse/script pipeline
	if *interactiveMode {
		if err := runInteractive(podcastsDir, pythonPath, eyeD3Dir); err != nil {
			log.Panic(err)
		}
		return
	}

	cwd := getCwd()
	if *doAll || *downloadPods {
		// If we are downloading we make sure we are not downloading into home or similar
		cwdCheck(cwd)
	}

	if *doAll {
		parseThem(confFilePath)
		plan := planDownloads(scanPaths)
		writeDownloadScript(podcastsDir, plan)
		if len(plan) > 0 {
			downloadPlannedPods(podcastsDir, plan)
		}
		// Reconcile and tag on every run, not just runs that downloaded
		// something: a batch interrupted part-way through tagging would
		// otherwise sit untagged until a new episode happened along. Both are
		// no-ops when there's nothing outstanding
		updateDatabaseForDownloads()
		tagThosePods(podcastsDir, pythonPath, eyeD3Dir)
	} else {
		if *parseOptPtr {
			parseThem(confFilePath)
		}

		if *seeOptPtr {
			_ = generateDownloadList(podcastsDir, scanPaths)
		}

		if *downloadPods {
			plan := planDownloads(scanPaths)
			if len(plan) > 0 {
				downloadPlannedPods(podcastsDir, plan)
			}
		}

		if *postDlUpdate {
			updateDatabaseForDownloads()
		}

		if *tagPods {
			// Nothing to tag having been asked to tag is usually a missing -u
			if tagThosePods(podcastsDir, pythonPath, eyeD3Dir) == 0 {
				fmt.Println("Did you run -u after downloading with -d ?")
			}
		}

		if *listLatestPods {
			latestPodsFromDb(confFilePath)
		}
	}
}
