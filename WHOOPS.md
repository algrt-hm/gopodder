# Bugs found

## Lapsed private feed served previews; failed downloads left stubs (2026-12-19)

A Substack subscription (Capital Flows and Asset Markets) lapsed in September.
From 2026-09-16 the private feed URL quietly served the public feed instead:
the title lost its "(private feed for …)" suffix and paid episodes' enclosures
became short previews. The title change was applied as an in-place
podcast rename and logged, but only in `pods.log`, so nobody saw it, and
the downgraded feed went on being downloaded for three months.

Resubscribing produced a new feed URL, which exposed the next problem:
`episodes.file` was frozen at the URL first seen, so deleting the previews
would only have re-downloaded previews. 31 `episodes` rows and 30 `downloads`
rows had to be purged by hand. Checking the rest of the library turned up
more:

- **6,432 rows held a stale enclosure URL** (5,384 still in feeds). Signed and
  tokenised URLs expire, so any retry was using a dead link.
- **102 "stub" files under 1 KB.** `wget -O file` creates the file before it
  knows the answer, so a 403/404 left a 0-byte file; `-u` registered it, `-t`
  wrote an ID3 header onto it, and the resulting tag-only file's hash made
  the episode look downloaded forever. `--no-clobber` would have refused a
  retry anyway. 77 of them are dated March 2026.
- **Two episodes wrongly skipped as re-issues** by rule 3a's containment
  test: "ASIA LEADS THE US - SOFTBANK SPECIAL" (against "ASIA LEADS THE US",
  76 runs) and "PPF+ Bonus: An Ageing World: The Problem of Gerontocracy –
  What's the Cure?" (part two of the main episode, skipped since 2026-10-01).
- **Feed URLs were pasted unescaped into `download_pods.sh`**, so a URL
  containing a single quote would have run as shell.
- **One "database is locked" panic** (2026-12-12 16:00): `tagThosePods` held
  a read cursor open for the whole tagging pass, locking out a second
  process for longer than the 5 s busy timeout.

Fixes:

- `db.go`: every parse refreshes an existing row's `file`, `format` and
  `updated`, and stores the feed's `enclosure_length`. `file_url_hash` and
  `guid` are deliberately left alone (legacy filenames and rule 1 depend on
  them).
- `download.go`: `-d` downloads from Go, one `wget` per episode with no
  shell, into a hidden `.part-<hash>` file that is renamed only when the
  body is at least 4 KB and not text. The part name must not contain `mp3`:
  the directory scanners accept any five-dash name containing it, so
  `X.mp3.part` would have been registered as a podcast file. A refusal (4xx,
  including the exit-6 that wget gives for a 401, or an unusable body) is
  counted in `download_failures`; after three on the same URL the episode
  stops being queued until the feed serves a new URL. DNS failures, timeouts
  and 5xx are never counted, so an outage cannot write episodes off.
  `tagSinglePod` refuses files under 4 KB.
- `stubs.go`: `--prune-stubs` / `--prune-stubs-delete`. Stubs with another
  copy are deleted; stubs still in the feed are deleted so the next run
  re-downloads them; stubs gone from the feed are tried once and, if refused,
  deleted and recorded as given up. The "another copy" test mirrors the
  download guard exactly — a first version also accepted a same-guid sibling
  in another podcast on a matching date alone, which the guard does not, so
  in the replay two stubs were deleted and queued again on the next run.
- `skip.go`: for rule 3a, a title containing a much shorter one (ratio under
  0.70) only counts when the longer title carries an edition "Label: " prefix,
  and a one-sided `bonus` marker vetoes the title fallback (rules 3 and 3a).
  A plain 0.70 ratio was rejected: it would have un-skipped "Diet Coke Habit"
  against "WS More or Less: Diet Coke Habit; 'Contained' Wildfires", one of
  the duplicates the 2026-07-20 fix exists for.
- `db.go`/`utils.go`: a podcast rename now also writes a line to
  `alerts.log` — without the feed URL, which carries the subscriber's token.
  The ID3 album drops a trailing "(private feed for …)" / "(🔓 for …)".
- `gopodder.go`/`db.go`: `tagThosePods` reads its work list and closes the
  cursor before tagging; busy timeout raised to 60 s; `-u` and the tagged_at
  updates run in one transaction each.
- `utils.go`: a title with no ASCII letters now transforms to "Untitled"
  instead of "", and the latent `No tTitle` panic is gone.

Rejected: finding previews by comparing the feed's `<enclosure length>` with
the size on disk. It worked for Substack, whose lengths are exact, but across
all 36 feeds it flags 2,647 of 7,256 files — several publishers (FT News
Briefing, Unhedged, The Story of Money, The Econoclasts) report lengths well
above what they serve, and five feeds report nothing.

Verified by replaying old and new binaries against a copy of the live db
(21,131 episodes) and a mock of the podcasts dir with the real names and
sizes: before a parse the only change in the queue is the PPF+ Bonus
episode; after a parse 5,711 URLs are refreshed, none left stale, and
`file_url_hash`, `guid` and titles are unchanged on every row. The ten
near-date skips ever recorded are a unit test: eight still skip, two download.
Stub cleanup classifies the 102 stubs 35 / 48 / 19; applied, the next plan
queues exactly the 48 and nothing else, and the 19 dead URLs (403, 404, 410)
are recorded as given up. Lock: with a second process writing during a
250-file tagging pass, 8 of about 10 writes were locked out before the
cursor change and none of 20 after.

Cleanup, on the gopodder host after deploying and letting one normal run
refresh the URLs: back up the db, `--prune-stubs`, compare with 35 / 48 / 19,
then `--prune-stubs-delete`.

## Cross-edition re-issues re-downloaded (2026-07-20)

The BBC re-served a batch of 2015–2025 More or Less episodes in the feed with
Radio 4-style titles, fresh guids, and the Radio 4 broadcast dates. Nine were
downloaded as "fresh"; seven of those were episodes already on disk as the
World Service editions ("WS MoreOrLess: Climate Change", "WS More or Less:
Diet Coke Habit; 'Contained' Wildfires", …) published 1–8 days after the
Radio 4 date. The retitle gate caught the four re-issues whose date matched
exactly, but:

- rule 3 (same date + overlapping title) can't see a date shifted by even a
  day;
- rule 3b (identical raw title, any date) can't see the "WS …:" prefix or
  even a case-only change ("Should We Have…" vs "Should we have…");
- "Part One" vs "Part 1" tripped the digit-sequence guard;
- "Climate Change" (14 runes, 2 content words) is below both the containment
  and word-set thresholds even against its exact WS twin.

Only the pangolins (2020-06-13) and Hong Kong Covid (2022-03-27) episodes
were genuinely new — both filled real gaps in the weekly sequence.

Fixes, all in `skip.go`:

- Rule 3a: a downloaded same-podcast sibling published within ±10 days whose
  title is *strictly* equivalent — normalized equality, long containment, or
  equality after stripping a short "Label: " prefix — skips. Deliberately
  tighter than the same-date rule: across dates the word-set path would let
  a daily feed's recurring topic titles collide.
- Spelled-out numbers normalize to digits, so "Part One" ≡ "Part 1" and
  "Part One" vs "Part Two" now hits the digit guard.
- Preview guard: a preview/teaser marker on exactly one side vetoes every
  overlap path, so a downloaded "Preview: X" can never suppress the full
  "X" (previously the containment path would have paired them).

Verified by replaying the pre-run state against a copy of the live db
(19,827 episodes, 44 pending): the near-date rule skips exactly the seven
cross-edition duplicates, the four same-date skips still fire, and the two
genuinely new episodes still download. No other pending row matches.

Cleanup: `cleanup_more_or_less_reissues.sh` (run on the gopodder host AFTER
deploying the fix — it greps the binary for the rule-3a reason string and
refuses to run otherwise) deletes the seven duplicate files and their
downloads rows, keeping the episodes rows so rule 3a re-skips them on the
next parse. It verifies the WS keepers via the db registry only and never
touches /bronze (2026-07-18 zio_wait hang). Dry run by default.

## Whole podcast re-downloaded after publisher rename (2026-07-09)

The BBC renamed the show in feed `podcasts.files.bbci.co.uk/p02nrvk3.rss`
from "Arts & Ideas" to "Free Thinking" (programme link changed to
`b0144txn`). Podcasts are keyed by title and the episode hash is
MD5(podcast title + episode title), so the 09:55 run saw a brand-new
podcast, inserted 1,486 episode rows under new hashes, and queued the entire
back catalogue for download:

```
./gopodder 2026/07/09 09:55:20 db.go:321: Free Thinking is not in the db and seems to be a new podcast, adding
1510 podcasts are in the feeds which have not been downloaded after fn title scan
```

31 duplicate files (~1.6 GB) landed before cron.sh was killed. The 2026-07-05
guid guard in skip.go never fired because it groups by (podcast, guid), and
the podcast title is exactly what changed; the either-hash twin check never
fired because BBC download URLs are signed/rotating (only 74/1,486 rows
matched by `file_url_hash`). The item guids themselves were stable across the
rename — 1,194/1,486 identical.

Fixes:

- `db.go`: rename detection at parse time — a feed title not in the db is
  only a new podcast if its episode guids don't overwhelmingly (≥3 and ≥half)
  belong to one existing podcast; otherwise the podcast is renamed in place
  (`podcasts.title`, `episodes.podcast_title`), episode hashes deliberately
  untouched since the hash is what ties a row to its file on disk.
- `db.go`: on an episode-hash miss, a corroborated same-(podcast, guid)
  sibling (same published date or materially overlapping title) is refreshed
  in place instead of inserting a twin row.
- `skip.go`: download-time backstop — a downloaded same-guid episode of
  ANOTHER podcast with a corroborating title marks the row as a rename
  duplicate.

Verified by replaying the pre-run state (incident db + the real feed):
rename detected (1205/1525 guids), 1,194 episodes refreshed in place, 312
inserted (stale-guid repeats + genuinely new), 266 of those covered by the
same-date/title rule at download time. Residual worst case ~46 episodes vs
1,486.

Cleanup: `cleanup_free_thinking_rename.sh` (run on the gopodder host after
deploying the fix) purges the mistaken "Free Thinking" rows so the next
parse applies the rename, and deletes the 31 duplicate files.

### Residual: repeats re-downloaded after the rename fix (same day)

The 10:59 run applied the rename correctly but still queued 45 episodes: 26
were BBC repeats — same episode title, but a NEW guid and the re-broadcast
date, so neither the guid fallback (guid changed) nor the same-date skip
rule (date changed) caught them; 19 were 2011-era episodes genuinely new to
the collection. 10 duplicate files landed before cron.sh was killed again.

Pre-rename this case could not exist: the episode hash is md5(podcast +
title), so a same-(podcast, title) feed item always collapsed into the
existing row at ingestion. The rename split that identity for every
pre-rename row, so BBC repeats would have kept trickling in as "new"
downloads indefinitely. Fixes, both provably no more aggressive than the
pre-rename hash identity:

- `db.go`: ingestion fallback extended — hash miss, no guid sibling, but a
  same-(podcast, exact title) sibling exists → refresh that row in place.
- `skip.go` rule 3b: an already-downloaded same-podcast episode with the
  identical raw title skips, any date.

Verified by replaying the post-rename live db + real feed: after dropping
the 292 exact-title twin rows, re-ingesting the feed mints zero rows (1,505
matched by guid or title). Cleanup: `cleanup_free_thinking_residual.sh`
drops the twin rows, deletes the 10 duplicate files, and keeps the genuinely
new ones. Expect ~17 legitimate Free Thinking downloads on the next run
(back-catalogue episodes never held).

## Retitled episodes re-downloaded (2026-07-05)

The 18:05 run downloaded four "new" Knowledge Project episodes dated March–April 2026:

```
./gopodder 2026/07/05 18:06:04 gopodder.go:430: Pods for download are
The_Knowledge_Project-2026-04-22-Ai_Goes_Parabolic_OpenAI_Co_Founder_Greg_Brockman-abc3f058....mp3
The_Knowledge_Project-2026-04-14-The_Magic_of_Thinking_Big_Xpo_Ceo_Mario_Harik-0a339d3c....mp3
...
```

All four were retitles of episodes already on disk under 3–5 other names each (The Knowledge Project retitles episodes repeatedly; ~900MB of duplicates in this run alone). The episode hash is an MD5 of podcast title + episode title, so every retitle mints a new hash, and the prefix twin backstop only catches identical titles.

The db already held the answer: the feed `guid` is stable across every retitle, 100% populated (19,699/19,699 rows), and same-(podcast, guid) groups across the whole db were all confirmed retitles (~340 redundant rows over 31 shows; The Econoclasts alone had 128).

Fixes:

- `skip.go`: download-time guard — skip when a same-(podcast, guid) sibling already has a file, or (for guid-rotating feeds) same podcast + date + materially overlapping title, digit-guarded so "Part 1"/"Part 2" and same-day daily-feed episodes never merge. Skips are recorded in the new `skipped_episodes` table.
- `--dedup-guid` / `--dedup-guid-delete`: cleanup pass merging the historical copies (dry-run plan on 2026-07-05: 318 duplicates + 33 stubs, 24 GiB reclaimable, 6 MANUAL holds for retitles that also shifted the published date).

Verified by replaying the pre-run state: the guard skips exactly the four duplicates and still downloads the genuinely new episode from the same run.

## `NULL` `podcast_title`

Somehow adding an empty new podcast

```
./gopodder 2025/06/20 01:01:46 gopodder.go:689: Parsing https://feeds.acast.com/public/shows/6478a825654260001190a7cb
./gopodder 2025/06/20 01:01:46 gopodder.go:508:  is not in the db and seems to be a new podcast, adding
./gopodder 2025/06/20 01:01:48 gopodder.go:689: Parsing https://feeds.acast.com/public/shows/7144a390-7a86-440e-9b2e-db712c18368c
./gopodder 2025/06/20 01:02:06 gopodder.go:689: Parsing https://feeds.acast.com/public/shows/73fe3ede-5c5c-4850-96a8-30db8dbae8bf
./gopodder 2025/06/20 01:02:07 gopodder.go:508:  is not in the db and seems to be a new podcast, adding
```

Taking <https://feeds.acast.com/public/shows/73fe3ede-5c5c-4850-96a8-30db8dbae8bf> this is `FT News Briefing`

Then when running:

```
./gopodder 2025/06/20 01:10:43 gopodder.go:119: sql: Scan error on column index 0, name "podcast_title": converting NULL to string is unsupported (called from: 937)
```

a.k.a

```
./gopodder 2025/07/18 17:07:47 utils.go:35: sql: Scan error on column index 0, name "podcast_title": converting NULL to string is unsupported (called from: 177)
```

```
sqlite> select * from podcasts where title is null;
||||||2023-10-16T19:55:06+01:00|2023-10-16T19:55:06+01:00
||||||2025-06-20T01:00:00+01:00|2025-06-20T01:00:00+01:00
||||||2025-06-20T01:00:00+01:00|2025-06-20T01:00:00+01:00
sqlite> delete from podcasts where title is null;
```

Looks like there are various episodes where podcast_title is indeed null

```
sqlite> select count(*) from episodes where podcast_title is null;
2081
```

After removing these it looks like we're off the the races

Have added some validation around `podcast_title` to make sure it's a sensible string -- will bork if not

To check everything is hunky-dory  in future we might run

```sql
select * from podcasts where title is null;
select * from episodes where podcast_title is null;
```
