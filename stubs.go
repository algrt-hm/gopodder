package main

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

const (
	stubGroupA       = "A"       // same-guid sibling has a real copy on disk or in archived_episodes
	stubGroupB       = "B"       // still in the feed, no other copy -> delete stub; next run downloads it
	stubGroupC       = "C"       // gone from the feed, no other copy -> try once, then delete and record given up
	stubGroupUnowned = "unowned" // no episodes row -> report and leave untouched
)

type stubEpisode struct {
	epHash       string
	fileURLHash  string
	podcastTitle string
	title        string
	published    string
	lastSeen     string
	guid         string
	fileURL      string
}

type stubPlanItem struct {
	group      string
	file       dedupFile
	ep         stubEpisode
	keeperPath string // populated for Group A
}

// loadStubEpisodes loads all episodes rows for stub classification, returning
// maps by episode hash and by file_url_hash (for legacy-named files).
func loadStubEpisodes(dbFile string) (map[string]stubEpisode, map[string]string, error) {
	byHash := make(map[string]stubEpisode)
	url2ep := make(map[string]string)

	db, err := openDB(dbFile)
	if err != nil {
		return nil, nil, err
	}
	defer db.Close()

	rows, err := db.Query(`
		SELECT podcastname_episodename_hash,
		       IFNULL(file_url_hash, ''),
		       IFNULL(podcast_title, ''),
		       IFNULL(title, ''),
		       IFNULL(published, IFNULL(first_seen, '')),
		       IFNULL(last_seen, ''),
		       IFNULL(guid, ''),
		       IFNULL(file, '')
		FROM episodes;`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var e stubEpisode
		if err := rows.Scan(&e.epHash, &e.fileURLHash, &e.podcastTitle, &e.title, &e.published, &e.lastSeen, &e.guid, &e.fileURL); err != nil {
			return nil, nil, err
		}
		byHash[e.epHash] = e
		if e.fileURLHash != "" {
			url2ep[e.fileURLHash] = e.epHash
		}
	}
	return byHash, url2ep, rows.Err()
}

// loadArchivedPaths returns archived_episodes hash -> archived_path.
func loadArchivedPaths(dbFile string) (map[string]string, error) {
	out := make(map[string]string)
	db, err := openDB(dbFile)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	rows, err := db.Query(`SELECT podcastname_episodename_hash, IFNULL(archived_path, '') FROM archived_episodes;`)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no such table") {
			return out, nil
		}
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var h, p string
		if err := rows.Scan(&h, &p); err != nil {
			return nil, err
		}
		out[h] = p
	}
	return out, rows.Err()
}

// planStubPrune classifies failed-download stubs (< dedupStubMaxBytes) in
// primaryDir into Groups A, B, C (and unowned). Only files in primaryDir are
// candidates; files in archive paths are consulted only as potential Group A
// keepers and are never touched. Pure (no filesystem or DB access).
func planStubPrune(
	primaryDir string,
	allFiles []dedupFile,
	episodes map[string]stubEpisode,
	url2ep map[string]string,
	archived map[string]string,
	now time.Time,
) []stubPlanItem {
	// Index mounted real files (>= dedupBigKeeperMinBytes) by episode hash and raw hash.
	bigByEp := make(map[string][]dedupFile)
	for _, f := range allFiles {
		if f.size < dedupBigKeeperMinBytes {
			continue
		}
		epHash := ""
		if _, ok := episodes[f.hash]; ok {
			epHash = f.hash
		} else if eh, ok := url2ep[f.hash]; ok {
			epHash = eh
		}
		if epHash != "" {
			bigByEp[epHash] = append(bigByEp[epHash], f)
		}
	}

	// Index episodes by guid for Group A sibling lookup.
	byGuid := make(map[string][]stubEpisode)
	for _, ep := range episodes {
		if ep.guid != "" {
			byGuid[ep.guid] = append(byGuid[ep.guid], ep)
		}
	}
	for g := range byGuid {
		sort.Slice(byGuid[g], func(i, j int) bool {
			return byGuid[g][i].epHash < byGuid[g][j].epHash
		})
	}

	realCopyFor := func(ep stubEpisode, excludePath string) string {
		for _, bf := range bigByEp[ep.epHash] {
			if bf.path != excludePath {
				return bf.path
			}
		}
		if p, ok := archived[ep.epHash]; ok {
			if p != "" {
				return "archived:" + p
			}
			return "archived:" + ep.epHash
		}
		if ep.fileURLHash != "" {
			if p, ok := archived[ep.fileURLHash]; ok {
				if p != "" {
					return "archived:" + p
				}
				return "archived:" + ep.fileURLHash
			}
		}
		return ""
	}

	// Collect stub candidates from primaryDir only.
	stubs := make([]dedupFile, 0)
	for _, f := range allFiles {
		if f.dir == primaryDir && f.size < dedupStubMaxBytes {
			stubs = append(stubs, f)
		}
	}
	sort.Slice(stubs, func(i, j int) bool {
		return stubs[i].name < stubs[j].name
	})

	items := make([]stubPlanItem, 0, len(stubs))
	for _, f := range stubs {
		epHash := ""
		if _, ok := episodes[f.hash]; ok {
			epHash = f.hash
		} else if eh, ok := url2ep[f.hash]; ok {
			epHash = eh
		}
		if epHash == "" {
			items = append(items, stubPlanItem{group: stubGroupUnowned, file: f})
			continue
		}
		ep := episodes[epHash]

		// Group A: either this episode itself or a same-guid sibling has a real
		// copy (>= dedupBigKeeperMinBytes on a mounted scan path, or in
		// archived_episodes).
		//
		// Group A is only safe when the download planner will also treat the
		// episode as covered once the stub is gone, so the sibling test must
		// mirror planDownloadSkips: a same-podcast guid sibling counts outright
		// (rule 1), a sibling in ANOTHER podcast only with a materially
		// overlapping title (rule 1b). A matching published date is NOT enough:
		// the planner would not skip on it, and the episode would be queued
		// again straight after its stub was deleted (2026-12-19: RWA's "The
		// Romanovs #5: ..." against "The Romanovs #6: ..." under the feed's
		// other name — same guid and date, but the digit guard keeps the
		// planner from pairing them). Such stubs fall through to group B/C.
		keeper := realCopyFor(ep, f.path)
		if keeper == "" && ep.guid != "" {
			for _, sib := range byGuid[ep.guid] {
				if sib.epHash == ep.epHash {
					continue
				}
				if sib.podcastTitle != ep.podcastTitle && !materialTitleOverlap(ep.title, sib.title) {
					continue
				}
				if kp := realCopyFor(sib, f.path); kp != "" {
					keeper = kp
					break
				}
			}
		}
		if keeper != "" {
			items = append(items, stubPlanItem{
				group:      stubGroupA,
				file:       f,
				ep:         ep,
				keeperPath: keeper,
			})
			continue
		}

		// Group B vs C: still in feed (live) vs gone from feed. "Live" is
		// the dedup passes' 7-day window, not "seen by the latest parse", so
		// a feed that was unreachable for a few days does not push its stubs
		// into group C. Erring towards B is safe: the planner queues the
		// episode, and if its URL really is dead the give-up rule retires it
		// after downloadMaxFailures refusals.
		if lastSeenIsLive(ep.lastSeen, now) {
			items = append(items, stubPlanItem{group: stubGroupB, file: f, ep: ep})
		} else {
			items = append(items, stubPlanItem{group: stubGroupC, file: f, ep: ep})
		}
	}
	return items
}

// executeStubPlan prints and (when apply is true) executes a stub cleanup plan.
// Group A and B deletions reuse executeDedupPlan. Group C makes no network
// requests in dry-run mode; on apply it tries each stored URL once through
// downloadEpisode, retiring definite refusals via download_failures and leaving
// transient errors untouched.
func executeStubPlan(items []stubPlanItem, scanPaths []string, apply bool) error {
	abActions := make([]dedupAction, 0)
	groupC := make([]stubPlanItem, 0)
	unowned := make([]stubPlanItem, 0)
	counts := make(map[string]int)

	for _, item := range items {
		counts[item.group]++
		switch item.group {
		case stubGroupA:
			abActions = append(abActions, dedupAction{
				kind:       actStub,
				file:       item.file,
				keeperPath: item.keeperPath,
			})
		case stubGroupB:
			abActions = append(abActions, dedupAction{
				kind:   actStub,
				file:   item.file,
				reason: "still in feed; next run will re-download",
			})
		case stubGroupC:
			groupC = append(groupC, item)
		case stubGroupUnowned:
			unowned = append(unowned, item)
		}
	}

	if len(abActions) > 0 {
		// "" = no "Re-run with ..." hint from the dedup pass; the stub
		// summary below prints it once for the whole plan.
		if err := executeDedupPlan(abActions, scanPaths, apply, ""); err != nil {
			return err
		}
	}

	for _, item := range unowned {
		fmt.Printf("MANUAL (no episodes row): %s (%d bytes)\n", item.file.path, item.file.size)
	}

	cRecovered := 0
	cGivenUp := 0
	cTransient := 0

	if len(groupC) > 0 {
		if !apply {
			for _, item := range groupC {
				fmt.Printf("group C (gone from feed): %s (%d bytes) — try once, then delete and record as given up\n",
					item.file.path, item.file.size)
			}
		} else {
			db, err := openDB(dbFileName)
			if err != nil {
				return err
			}
			defer db.Close()

			for _, item := range groupC {
				definite, dlErr := downloadEpisode(item.ep.fileURL, item.file.path, item.ep.epHash)
				if dlErr == nil {
					if _, err := db.Exec(`UPDATE downloads SET tagged_at = NULL WHERE filename = ?;`, item.file.name); err != nil {
						return err
					}
					if err := clearDownloadFailure(db, item.ep.epHash); err != nil {
						return err
					}
					fmt.Printf("recovered group C stub: %s\n", item.file.path)
					cRecovered++
					continue
				}
				if definite {
					tx, err := db.Begin()
					if err != nil {
						return err
					}
					urlHash := md5Hex(item.ep.fileURL)
					errMsg := "stub pruned: " + dlErr.Error()
					if err := recordDownloadFailureAtThreshold(tx, item.ep.epHash, urlHash, errMsg); err != nil {
						_ = tx.Rollback()
						return err
					}
					if _, err := tx.Exec(`DELETE FROM downloads WHERE filename = ?;`, item.file.name); err != nil {
						_ = tx.Rollback()
						return err
					}
					if err := tx.Commit(); err != nil {
						return err
					}
					if err := os.Remove(item.file.path); err != nil {
						return err
					}
					fmt.Printf("deleted group C stub and recorded as given up: %s (%v)\n", item.file.path, dlErr)
					cGivenUp++
					continue
				}
				fmt.Printf("left group C stub (transient error, retry later): %s (%v)\n", item.file.path, dlErr)
				cTransient++
			}
		}
	}

	mode := "Dry run"
	if apply {
		mode = "Applied"
	}
	fmt.Printf("\n%s stub summary: %d total (group A sibling=%d, group B live=%d, group C gone=%d, unowned=%d)\n",
		mode, len(items), counts[stubGroupA], counts[stubGroupB], counts[stubGroupC], counts[stubGroupUnowned])
	if apply && len(groupC) > 0 {
		fmt.Printf("Group C results: %d recovered, %d deleted & recorded as given up, %d left (transient error)\n",
			cRecovered, cGivenUp, cTransient)
	}
	if !apply && len(items) > 0 {
		fmt.Println("Re-run with --prune-stubs-delete to apply.")
	}
	return nil
}

// runPruneStubs scans scanPaths (deleting only from primaryDir = scanPaths[0]),
// classifies stubs into Groups A/B/C, and prints or applies the cleanup plan.
func runPruneStubs(scanPaths []string, apply bool) error {
	episodes, url2ep, err := loadStubEpisodes(dbFileName)
	if err != nil {
		return err
	}
	archived, err := loadArchivedPaths(dbFileName)
	if err != nil {
		return err
	}
	files, err := gatherDedupFiles(scanPaths)
	if err != nil {
		return err
	}
	items := planStubPrune(scanPaths[0], files, episodes, url2ep, archived, time.Now())
	return executeStubPlan(items, scanPaths, apply)
}
