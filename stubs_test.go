package main

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlanStubPruneThreeWayGrouping(t *testing.T) {
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	liveTS := now.Add(-2 * time.Hour).Format(time.RFC3339)
	goneTS := now.Add(-30 * 24 * time.Hour).Format(time.RFC3339)

	primaryDir := "/pods"
	archiveDir := "/archive"

	hAStubMounted := md5Hex("ShowA" + "Old Title Mounted")
	hAKeeperMounted := md5Hex("ShowA" + "New Title Mounted")
	hAStubArchived := md5Hex("ShowA" + "Old Title Archived")
	hAKeeperArchived := md5Hex("ShowA" + "New Title Archived")
	hSmallSibStub := md5Hex("ShowA" + "Small Sib Stub")
	hSmallSibOther := md5Hex("ShowA" + "Small Sib Other")
	hBStub := md5Hex("ShowB" + "Live Ep")
	hCStub := md5Hex("ShowC" + "Gone Ep")
	hArchStub := md5Hex("ShowD" + "Archive Stub")
	hUnowned := md5Hex("ShowE" + "No Row")

	episodes := map[string]stubEpisode{
		hAStubMounted:    {epHash: hAStubMounted, podcastTitle: "ShowA", title: "Old Title Mounted", guid: "g-mounted", lastSeen: goneTS, fileURL: "https://x/a1.mp3"},
		hAKeeperMounted:  {epHash: hAKeeperMounted, podcastTitle: "ShowA", title: "New Title Mounted", guid: "g-mounted", lastSeen: liveTS, fileURL: "https://x/a1-new.mp3"},
		hAStubArchived:   {epHash: hAStubArchived, podcastTitle: "ShowA", title: "Old Title Archived", guid: "g-arch", lastSeen: goneTS, fileURL: "https://x/a2.mp3"},
		hAKeeperArchived: {epHash: hAKeeperArchived, podcastTitle: "ShowA", title: "New Title Archived", guid: "g-arch", lastSeen: goneTS, fileURL: "https://x/a2-new.mp3"},
		// Sibling file is only 500 KB (< dedupBigKeeperMinBytes), so must NOT qualify as Group A.
		hSmallSibStub:  {epHash: hSmallSibStub, podcastTitle: "ShowA", title: "Small Sib Stub", guid: "g-small", lastSeen: liveTS, fileURL: "https://x/small1.mp3"},
		hSmallSibOther: {epHash: hSmallSibOther, podcastTitle: "ShowA", title: "Small Sib Other", guid: "g-small", lastSeen: liveTS, fileURL: "https://x/small2.mp3"},
		hBStub:         {epHash: hBStub, podcastTitle: "ShowB", title: "Live Ep", guid: "g-b", lastSeen: liveTS, fileURL: "https://x/b.mp3"},
		hCStub:         {epHash: hCStub, podcastTitle: "ShowC", title: "Gone Ep", guid: "g-c", lastSeen: goneTS, fileURL: "https://x/c.mp3"},
		hArchStub:      {epHash: hArchStub, podcastTitle: "ShowD", title: "Archive Stub", guid: "g-d", lastSeen: liveTS, fileURL: "https://x/d.mp3"},
	}

	makeFile := func(dir, name, hash string, size int64) dedupFile {
		return dedupFile{
			path: filepath.Join(dir, name),
			dir:  dir,
			name: name,
			hash: hash,
			size: size,
		}
	}

	allFiles := []dedupFile{
		makeFile(primaryDir, "ShowA-2026-01-01-Old_Mounted-"+hAStubMounted+".mp3", hAStubMounted, 200),
		makeFile(archiveDir, "ShowA-2026-01-01-New_Mounted-"+hAKeeperMounted+".mp3", hAKeeperMounted, dedupBigKeeperMinBytes+5000),
		makeFile(primaryDir, "ShowA-2026-01-02-Old_Arch-"+hAStubArchived+".mp3", hAStubArchived, 200),
		makeFile(primaryDir, "ShowA-2026-01-03-Small_Sib_Stub-"+hSmallSibStub+".mp3", hSmallSibStub, 200),
		makeFile(primaryDir, "ShowA-2026-01-03-Small_Sib_Other-"+hSmallSibOther+".mp3", hSmallSibOther, 500_000),
		makeFile(primaryDir, "ShowB-2026-01-04-Live_Ep-"+hBStub+".mp3", hBStub, 150),
		makeFile(primaryDir, "ShowC-2026-01-05-Gone_Ep-"+hCStub+".mp3", hCStub, 180),
		// Stub in archiveDir must never be selected.
		makeFile(archiveDir, "ShowD-2026-01-06-Arch_Stub-"+hArchStub+".mp3", hArchStub, 150),
		// Stub with no episodes row.
		makeFile(primaryDir, "ShowE-2026-01-07-No_Row-"+hUnowned+".mp3", hUnowned, 150),
	}

	archived := map[string]string{
		hAKeeperArchived: "/cold/archive/ShowA-2026-01-02-New_Arch-" + hAKeeperArchived + ".mp3",
	}

	items := planStubPrune(primaryDir, allFiles, episodes, map[string]string{}, archived, now)
	got := make(map[string]string)
	for _, it := range items {
		got[it.file.hash] = it.group
	}

	if _, found := got[hArchStub]; found {
		t.Fatalf("archive directory stub must never be included in prune plan")
	}

	want := map[string]string{
		hAStubMounted:  stubGroupA,
		hAStubArchived: stubGroupA,
		hSmallSibStub:  stubGroupB, // sibling < dedupBigKeeperMinBytes, episode is live -> Group B
		hBStub:         stubGroupB,
		hCStub:         stubGroupC,
		hUnowned:       stubGroupUnowned,
	}
	if len(got) != len(want) {
		t.Fatalf("got %d items %v, want %d items %v", len(got), got, len(want), want)
	}
	for h, wantGroup := range want {
		if got[h] != wantGroup {
			t.Errorf("hash %s: group = %q, want %q", h, got[h], wantGroup)
		}
	}
}

func TestPlanStubPruneCrossPodcastSiblingMirrorsPlanner(t *testing.T) {
	// A same-guid sibling in ANOTHER podcast only makes a stub redundant when
	// the download planner would also skip the episode once the stub is gone
	// (rule 1b: guid plus a materially overlapping title). A shared published
	// date alone is not enough — otherwise the stub is deleted as "covered"
	// and the episode is queued again on the very next run.
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	goneTS := now.Add(-30 * 24 * time.Hour).Format(time.RFC3339)
	primaryDir := "/pods"

	// The 2026-12-19 case: the feed's two names number the episode
	// differently, so the planner's digit guard keeps the rows apart.
	hRenumStub := md5Hex("RWA podcast: RSS feed" + "The Romanovs #5: Birth of the Russian Empire & The Northern War")
	hRenumSib := md5Hex("RWA podcast: Dezinformatsiya RSS feed" + "The Romanovs #6: Birth of the Russian Empire & The Northern War")
	// A plain rename of the podcast: same title, so the planner pairs them.
	hSameStub := md5Hex("Bungacast (Patreon feed)" + "Reading Club: Legitimacy")
	hSameSib := md5Hex("Aufhebunga Bunga (Patreon)" + "Reading Club: Legitimacy")

	episodes := map[string]stubEpisode{
		hRenumStub: {epHash: hRenumStub, podcastTitle: "RWA podcast: RSS feed", guid: "91366813",
			title: "The Romanovs #5: Birth of the Russian Empire & The Northern War", published: "2023-10-20T10:00:00Z", lastSeen: goneTS, fileURL: "https://x/r5.mp3"},
		hRenumSib: {epHash: hRenumSib, podcastTitle: "RWA podcast: Dezinformatsiya RSS feed", guid: "91366813",
			title: "The Romanovs #6: Birth of the Russian Empire & The Northern War", published: "2023-10-20T10:00:00Z", lastSeen: goneTS, fileURL: "https://x/r6.mp3"},
		hSameStub: {epHash: hSameStub, podcastTitle: "Bungacast (Patreon feed)", guid: "86000001",
			title: "Reading Club: Legitimacy", published: "2023-07-04T10:00:00Z", lastSeen: goneTS, fileURL: "https://x/l1.mp3"},
		hSameSib: {epHash: hSameSib, podcastTitle: "Aufhebunga Bunga (Patreon)", guid: "86000001",
			title: "Reading Club: Legitimacy", published: "2023-07-05T10:00:00Z", lastSeen: goneTS, fileURL: "https://x/l2.mp3"},
	}
	file := func(name, hash string, size int64) dedupFile {
		return dedupFile{path: filepath.Join(primaryDir, name), dir: primaryDir, name: name, hash: hash, size: size}
	}
	allFiles := []dedupFile{
		file("Rwa-2023-10-20-The_Romanovs-"+hRenumStub+".mp3", hRenumStub, 169),
		file("Rwa_Dez-2023-10-20-The_Romanovs-"+hRenumSib+".mp3", hRenumSib, dedupBigKeeperMinBytes+1),
		file("Bungacast-2023-07-04-Reading_Club-"+hSameStub+".mp3", hSameStub, 143),
		file("Aufhebunga-2023-07-05-Reading_Club-"+hSameSib+".mp3", hSameSib, dedupBigKeeperMinBytes+1),
	}

	got := make(map[string]string)
	for _, it := range planStubPrune(primaryDir, allFiles, episodes, map[string]string{}, map[string]string{}, now) {
		got[it.file.hash] = it.group
	}
	if got[hRenumStub] != stubGroupC {
		t.Errorf("renumbered cross-podcast sibling on the same date: group = %q, want %q", got[hRenumStub], stubGroupC)
	}
	if got[hSameStub] != stubGroupA {
		t.Errorf("same-titled cross-podcast sibling: group = %q, want %q", got[hSameStub], stubGroupA)
	}

	// The property that matters: group A exactly when the planner would
	// skip the episode with its stub gone and the sibling's copy on disk.
	for _, pair := range [][2]string{{hRenumStub, hRenumSib}, {hSameStub, hSameSib}} {
		stub, sib := episodes[pair[0]], episodes[pair[1]]
		skips := planDownloadSkips([]downloadCandidate{
			{podcastTitle: stub.podcastTitle, published: stub.published, title: stub.title, episodeHash: stub.epHash, guid: stub.guid, have: false},
			{podcastTitle: sib.podcastTitle, published: sib.published, title: sib.title, episodeHash: sib.epHash, guid: sib.guid, have: true},
		})
		_, plannerSkips := skips[stub.epHash]
		if isA := got[stub.epHash] == stubGroupA; isA != plannerSkips {
			t.Errorf("%q: group A = %v but planner skips = %v; a group A stub the planner does not skip is re-queued after deletion",
				stub.title, isA, plannerSkips)
		}
	}
}

func TestRunPruneStubsDryRunAndApplyEndToEnd(t *testing.T) {
	tmpDir := useTempWorkingDir(t)
	createTablesIfNotExist()

	validAudio := fakeMP3Payload(8192)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/c-dead.mp3":
			w.WriteHeader(http.StatusNotFound)
		case "/c-recover.mp3":
			w.Header().Set("Content-Type", "audio/mpeg")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(validAudio)
		case "/c-transient.mp3":
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	db, err := sql.Open(sqlite3, dbFileName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	liveTS := time.Now().Format(time.RFC3339)
	goneTS := time.Now().Add(-30 * 24 * time.Hour).Format(time.RFC3339)

	// Set up:
	// - Group A: stub + big same-guid sibling
	// - Group B: live stub
	// - Group C dead (404): should be deleted & recorded as given up -> skipped by planDownloads until URL changes
	// - Group C recover (200): should replace stub & null tagged_at
	// - Group C transient (503): should be left untouched
	type epSpec struct {
		pod, title, guid, pub, lastSeen, url string
		fileSize                             int // 0 means no file
		tagged                               bool
	}
	specs := []epSpec{
		{"ShowA", "Old Retitle", "guid-a", "2026-05-01T00:00:00Z", goneTS, srv.URL + "/a-old.mp3", 200, true},
		{"ShowA", "New Retitle", "guid-a", "2026-05-01T00:00:00Z", liveTS, srv.URL + "/a-new.mp3", dedupBigKeeperMinBytes + 100, true},
		{"ShowB", "Live Stub", "guid-b", "2026-06-01T00:00:00Z", liveTS, srv.URL + "/b-live.mp3", 200, true},
		{"ShowC", "Gone Dead", "guid-c1", "2025-01-01T00:00:00Z", goneTS, srv.URL + "/c-dead.mp3", 200, true},
		{"ShowC", "Gone Recover", "guid-c2", "2025-01-02T00:00:00Z", goneTS, srv.URL + "/c-recover.mp3", 200, true},
		{"ShowC", "Gone Transient", "guid-c3", "2025-01-03T00:00:00Z", goneTS, srv.URL + "/c-transient.mp3", 200, true},
	}

	hashes := make(map[string]string)
	filenames := make(map[string]string)
	for _, s := range specs {
		h := md5Hex(s.pod + s.title)
		hashes[s.title] = h
		fn := buildNonInteractiveFilename(s.pod, s.title, s.pub, h)
		filenames[s.title] = fn

		_, err := db.Exec(`
			INSERT INTO episodes (
				podcast_title, title, guid, published, first_seen, last_seen,
				podcastname_episodename_hash, file_url_hash, file
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);`,
			s.pod, s.title, s.guid, s.pub, s.pub, s.lastSeen, h, md5Hex(s.url), s.url)
		if err != nil {
			t.Fatalf("insert episode %s: %v", s.title, err)
		}

		if s.fileSize > 0 {
			if err := os.WriteFile(filepath.Join(tmpDir, fn), make([]byte, s.fileSize), 0666); err != nil {
				t.Fatalf("write file %s: %v", fn, err)
			}
			var taggedAt interface{}
			if s.tagged {
				taggedAt = ts
			}
			_, err = db.Exec(`
				INSERT INTO downloads (filename, hash, first_seen, last_seen, tagged_at)
				VALUES (?, ?, ?, ?, ?);`, fn, h, ts, ts, taggedAt)
			if err != nil {
				t.Fatalf("insert download %s: %v", fn, err)
			}
		}
	}

	// 1. Dry run must make ZERO network requests and leave all files intact.
	if err := runPruneStubs([]string{tmpDir}, false); err != nil {
		t.Fatalf("dry run runPruneStubs: %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("dry run made %d network requests, want 0", hits.Load())
	}
	for title, fn := range filenames {
		if _, err := os.Stat(filepath.Join(tmpDir, fn)); err != nil {
			t.Fatalf("dry run removed %s (%s): %v", title, fn, err)
		}
	}

	// 2. Apply mode.
	if err := runPruneStubs([]string{tmpDir}, true); err != nil {
		t.Fatalf("apply runPruneStubs: %v", err)
	}

	// Group A stub deleted; sibling keeper intact.
	if _, err := os.Stat(filepath.Join(tmpDir, filenames["Old Retitle"])); !os.IsNotExist(err) {
		t.Fatalf("expected Group A stub to be deleted")
	}
	if _, err := os.Stat(filepath.Join(tmpDir, filenames["New Retitle"])); err != nil {
		t.Fatalf("expected Group A keeper to survive: %v", err)
	}

	// Group B stub deleted and downloads row removed.
	if _, err := os.Stat(filepath.Join(tmpDir, filenames["Live Stub"])); !os.IsNotExist(err) {
		t.Fatalf("expected Group B stub to be deleted")
	}
	var dlCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM downloads WHERE filename = ?;`, filenames["Live Stub"]).Scan(&dlCount); err != nil || dlCount != 0 {
		t.Fatalf("expected Group B downloads row deleted, got count=%d err=%v", dlCount, err)
	}

	// Group C dead (404): file gone, downloads row gone, download_failures row at threshold.
	if _, err := os.Stat(filepath.Join(tmpDir, filenames["Gone Dead"])); !os.IsNotExist(err) {
		t.Fatalf("expected Group C dead stub to be deleted")
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM downloads WHERE filename = ?;`, filenames["Gone Dead"]).Scan(&dlCount); err != nil || dlCount != 0 {
		t.Fatalf("expected Group C dead downloads row deleted, got count=%d err=%v", dlCount, err)
	}
	failures := fetchDownloadFailures(dbFileName)
	fDead, ok := failures[hashes["Gone Dead"]]
	if !ok {
		t.Fatalf("expected download_failures row for Group C dead stub")
	}
	if fDead.attempts != downloadMaxFailures || fDead.fileURLHash != md5Hex(srv.URL+"/c-dead.mp3") || !strings.Contains(fDead.lastError, "stub pruned") {
		t.Fatalf("unexpected download_failures row for Group C dead stub: %+v", fDead)
	}

	// Group C recovered (200): file replaced with full audio, tagged_at nulled, no failure row.
	info, err := os.Stat(filepath.Join(tmpDir, filenames["Gone Recover"]))
	if err != nil {
		t.Fatalf("expected Group C recovered file on disk: %v", err)
	}
	if info.Size() != int64(len(validAudio)) {
		t.Fatalf("recovered file size = %d, want %d", info.Size(), len(validAudio))
	}
	var taggedAt sql.NullString
	if err := db.QueryRow(`SELECT tagged_at FROM downloads WHERE filename = ?;`, filenames["Gone Recover"]).Scan(&taggedAt); err != nil {
		t.Fatalf("query recovered downloads row: %v", err)
	}
	if taggedAt.Valid {
		t.Fatalf("expected tagged_at to be NULL on recovered Group C file, got %q", taggedAt.String)
	}
	if _, hasFail := failures[hashes["Gone Recover"]]; hasFail {
		t.Fatalf("recovered Group C episode must not have a download_failures row")
	}

	// Group C transient (503): stub left on disk, downloads row intact, no failure row.
	if _, err := os.Stat(filepath.Join(tmpDir, filenames["Gone Transient"])); err != nil {
		t.Fatalf("expected Group C transient stub to remain on disk: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM downloads WHERE filename = ?;`, filenames["Gone Transient"]).Scan(&dlCount); err != nil || dlCount != 1 {
		t.Fatalf("expected Group C transient downloads row kept, got count=%d err=%v", dlCount, err)
	}
	if _, hasFail := failures[hashes["Gone Transient"]]; hasFail {
		t.Fatalf("transient Group C episode must not have a download_failures row")
	}

	// 3. planDownloads after apply:
	// - Group B ("Live Stub") IS queued
	// - Group A ("Old Retitle") is NOT queued (skipped by Rule 1)
	// - Group C dead ("Gone Dead") is NOT queued (held back by download_failures)
	plan := planDownloads([]string{tmpDir})
	if len(plan) != 1 || plan[0].episodeHash != hashes["Live Stub"] {
		t.Fatalf("post-prune plan = %+v, want only Live Stub (%s)", plan, hashes["Live Stub"])
	}

	// 4. Refreshing episodes.file for Group C dead makes it eligible again.
	newDeadURL := srv.URL + "/c-dead-restored.mp3"
	if _, err := db.Exec(`UPDATE episodes SET file = ? WHERE podcastname_episodename_hash = ?;`, newDeadURL, hashes["Gone Dead"]); err != nil {
		t.Fatalf("update dead episode URL: %v", err)
	}
	plan = planDownloads([]string{tmpDir})
	foundRestored := false
	for _, item := range plan {
		if item.episodeHash == hashes["Gone Dead"] && item.url == newDeadURL {
			foundRestored = true
		}
	}
	if !foundRestored {
		t.Fatalf("expected Group C dead episode to become eligible after URL change, got plan=%+v", plan)
	}
}
