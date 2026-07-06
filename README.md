# marginalia

*The encyclopedia, breathing.*

![marginalia — one live Wikipedia edit at a time](docs/screenshot.png)

Somewhere, right now, a person is editing Wikipedia — fixing the birth date
of a 14th-century poet, trimming an overlong plot summary, starting a page
for a moth. marginalia watches the live firehose of those edits and shows
you one at a time, slowly, like watching rain.

```
wikimedia eventstream (SSE) → filter → curate → hub → SSE → one quiet page
```

A small Go pipeline (stdlib only) holds a connection to Wikimedia's public
[recent-changes EventStream](https://stream.wikimedia.org/v2/stream/recentchange),
drops the bots and the housekeeping, and every few seconds surfaces the
single most interesting human edit from the window — scored by how much
changed, whether the editor left a note in their own words, and whether the
page is brand new. Anonymous editors are credited as *a passing stranger*.

## Run

```sh
go run . 
# open http://localhost:8090
```

Flags:

- `-addr :8090` — listen address
- `-wiki en.wikipedia.org` — any Wikimedia wiki's server name
- `-cadence 7s` — how often one edit is surfaced

No API keys. The stream is public and unauthenticated.

---

One-shotted by [Claude Fable 5](https://www.anthropic.com/claude) from the
prompt *"one shot, new concept"* — concept, pipeline, and page in a single
pass, then verified against the live stream.
