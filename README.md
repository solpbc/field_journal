# field_journal

A curated collection of public domain and permissively-licensed media organized as a [solstone](https://github.com/solpbc/solstone) journal. Used for pipeline validation: transcription, speaker diarization, entity extraction, facet classification, and media retention.

## what's in here

The `journal/` directory follows solstone's `day/stream/segment/` structure — a multi-day fixture journal built from real-world audio and screen recordings. Media files are committed directly to git so anyone can clone and use the journal without downloading external resources.

The repo holds four different things. Each has its own use, so when you mention one, name which:

| Name it | What it is | Use it for |
|---|---|---|
| **the corpus** | every segment in `journal/` whose `source` in `manifest.json` is one of the recorded sources below: real people, under the licenses listed. Some have reference transcripts and speaker labels in `reference/` (`has_reference` in the manifest) | testing and measuring the pipeline (transcription, speaker separation, entities, facets) |
| **the verona week** | the `verona.audio` and `verona.screen` streams in `journal/20260209` to `journal/20260213`, written in `tools/verona/story/`: one invented working week with exact reference transcripts | anything other people will see, since nobody in it is real |
| **the verona demo journal** | a journal built from the verona week by a released solstone journal (`make demo`), under `.demo/`, and never committed | screenshots, walkthroughs and agent answers; say which journal version built it (its `demo-build.json` records it) |
| **the document corpus** | public-domain and open-licensed office, ebook, and text documents in `documents/corpus/`, indexed by `documents/manifest.json` | testing document extraction across Office, EPUB, OpenDocument, RTF, CSV, HTML, and EML |

## sources

| Source | License | What it provides |
|--------|---------|-----------------|
| [AMI Meeting Corpus](https://groups.inf.ed.ac.uk/ami/corpus/) | CC-BY 4.0 | Multi-party meeting recordings with ground-truth speaker labels and transcripts |
| [PSAI Computer Use Dataset](https://huggingface.co/datasets/anaisleila/computer-use-data-psai) | MIT | Real desktop screen capture — shopping, research, document editing |
| [LOC American English Dialect Recordings](https://citizen-dj.labs.loc.gov/loc-american-english-dialect-recordings/use/) | Unrestricted | Natural conversation, dialect interviews, oral histories |
| [NASA Press Conferences](https://images.nasa.gov/) | Public domain | Entity-dense multi-speaker briefings |
| [Hacker Public Radio](https://hackerpublicradio.org/) | CC-BY-SA 4.0 | Casual solo tech commentary, voice-memo texture |
| [CHiME-6 Dinner Parties](https://www.chimechallenge.org/challenges/chime6/) | CC-BY-SA 4.0 | Real-home far-field dinner-party recordings with overlap and cross-talk |
| [ICSI Meeting Corpus](https://groups.inf.ed.ac.uk/ami/icsi/) | CC-BY 4.0 | Recurring lab meetings with shared speakers across sessions |
| [VOiCES](https://iqtlabs.github.io/voices/) | CC-BY 4.0 | Far-field replayed LibriSpeech utterances at multiple mic distances for cross-device drift |
| [DiPCo Dinner Party Corpus](https://zenodo.org/records/8122551) | CDLA-Permissive-1.0 | Close-talk dinner-party speaker mixes with overlap-rich transcripts |
| verona (written by sol pbc) | CC-BY 4.0 | A synthetic working week: invented people, meetings, writing and projects, with exact reference transcripts |
| [NIST CSRC](https://csrc.nist.gov/) | Public domain (US government work) | Real `.docx`, `.xlsx`, and `.csv` templates and tables for document-extraction testing |
| [Apache Tika Test Documents](https://github.com/apache/tika) | Apache-2.0 | Compact parser fixtures across Office (`.docx`/`.xlsx`/`.xlsb`/`.pptx`/`.doc`/`.xls`/`.ppt`), ODF (`.odt`/`.ods`/`.odp`), `.rtf`, `.epub`, `.html`, `.eml`, and encrypted samples |
| [IDPF / W3C EPUB 3 Samples](https://github.com/IDPF/epub3-samples) | CC-BY-SA 3.0 (text US public domain) | Real multi-section EPUB 3 fixture (*The Waste Land*, 1922) |

Among the journal sources, the first nine are real recordings of real people, and **verona is the exception: it is fiction**, written for this repo, and nobody in it is a real person (see below). The final three sources live under `documents/corpus/`.

## verona: the synthetic week

`journal/20260209` to `journal/20260213` (streams `verona.audio` and `verona.screen`) hold one invented working week from the journal of **Juliet Capulet**, head of product at the fictional Capulet Industries. Her team and its partners recur across the days: Romeo and Benvolio at Montague Tech, Friar at Verona Ventures, Paris Duke at Ducal Freight, and the Balcony App, Schema Bridge and Mesh Routing projects. Monday, Tuesday, Thursday and Friday hold 15 entries between them: meetings, calls and voice memos, plus her screen while she writes a spec, triages a board, reviews code and drafts an email. **Wednesday is a full working day**, filled the way a real day fills a journal: 113 entries, with her screen in five-minute segments from about 8 to 6 (mail, team chat, documents, boards, web pages) and her meetings and calls alongside. Her lunch hour is her own: planning her dad's sixtieth, a call with her mom and lunch with her cousin Rosaline. The week continues the fictional Verona cast in the solstone journal's own test fixture.

- **Written, not recorded.** The scripts live in `tools/verona/story/` (`cast.json`, `week.json`, one file per entry in `days/`).
- **Rendered once, then committed.** `make verona-render` speaks each line with a stock text-to-speech voice (Gemini TTS, one voice per character, nobody's voice cloned), types each screen script out in headless Chromium, and refreshes the manifest. You only need it after changing a script.
- **Exact ground truth.** Every audio entry has `reference/verona/<id>/transcript.jsonl`, with each line's speaker, text and timing.

### the demo journal

`make demo` builds a journal containing **only** the verona week, so it never includes the real recordings. A test enforces this. The build needs `GOOGLE_API_KEY` and `minisign`. It:

1. installs the latest released solstone journal into an isolated home under `.demo/runtime/`, so your own install and service are untouched.
2. moves the week so that its Friday is the most recent Friday before today.
3. sets that journal up, locks its mark and pairs one invented device, `juliets-laptop`, the way an owner pairs a computer. The device reports that name, never this computer's own. The journal labels it "your computer", from the platform the device reports.
4. imports the week's calendar, then has the device deliver each segment through the journal's ingest, in the order it was recorded. No segment is written into the journal directly. The journal's own supervisor processes everything now rather than overnight (transcription, telling speakers apart, thinking, daily outputs), and the build waits for its activities to settle.
5. adds the people, companies and two projects Juliet works with through the journal's own `entities attach`, as an owner would. It adds each one only in a facet where the journal detected it.
6. builds the index, then writes `.demo/latest/demo-build.json`, which records the journal version, this repo's commit, the provider and model, the device, and those owner actions.

Speaker names stay "unknown voice". Teaching the journal Juliet's voice would also mark lines spoken by others with similar stock voices as hers, so the build leaves it out.

`tools/verona/demo.sh --port N --direct-port N` moves the build off 5115 and 7757, so you can build while another build is being served.

To make Wednesday today instead, run `tools/verona/demo.sh --today YYYY-MM-DD` after 6 pm Denver time, once the day's last entry has passed. The days before it move with it, and Thursday and Friday are left out, since they haven't happened yet.

`make demo-serve` opens the latest build's web app at `http://127.0.0.1:5115`. It also opens its local agent door at `http://127.0.0.1:7659/mcp`, with a read-only demo token written to `.demo/latest/mcp.json`, so any MCP client can ask the week a question. Port 7659 is fixed, so stop your own journal first if one runs on this computer.

`solstone call` finds a journal by port, not by folder. Before you query the demo from the command line, set `SOLSTONE_CONVEY_PORT` to its web app port (5115 for `make demo-serve`; for a build that is still running, the `--port` you gave it). Without it, the command can reach another journal on the same computer.

## directory structure

```
field_journal/
├── journal/              # day/stream/segment/ media tree
│   └── YYYYMMDD/
│       ├── field.audio/
│       │   └── HHMMSS_duration/
│       │       └── audio.wav
│       └── field.screen/
│           └── HHMMSS_duration/
│               └── screen.mp4
├── documents/            # public-domain and open-licensed document fixtures
│   ├── corpus/           # Office, EPUB, OpenDocument, RTF, CSV, HTML, EML files
│   └── manifest.json     # per-document format, license, size, SHA-256, source URL
├── manifest.json         # per-segment metadata (source, license, duration, what it exercises)
├── ATTRIBUTION.md        # detailed license info per source
├── tools/                # download/build scripts (python)
│   ├── sources/          # one module per source (ami, chime6, dipco, icsi, psai, loc, nasa, hpr, voices, verona)
│   ├── verona/           # the synthetic week: story, renderer, demo builder
│   └── build.py          # orchestrates download → slice → organize
└── tests/                # validation tests
```

## usage

Clone the repo and point solstone at `journal/` as the journal path:

```bash
git clone https://github.com/solpbc/field_journal.git
```

## building the journal from source

The `tools/` directory contains the scripts used to construct the journal from upstream sources. This provides full provenance and rebuildability:

```bash
make install
python tools/build.py
```

## development

```bash
make install    # set up dev environment
make test       # run validation tests
make ci         # full pre-commit check
make format     # auto-fix formatting
make clean      # remove build artifacts
```

### Configuration

`journal/config/` is gitignored — it holds live secrets. To (re)materialize a
minimal already-onboarded config for local testing:

```bash
make config         # write journal/config/journal.json from flags + env + .env
make config-force   # overwrite existing config (rotates convey.secret)
```

Provider keys are resolved in order: explicit flags to `tools/make_config.py`,
a local `.env` file in the repo root, then the process environment. `.env` is
gitignored. All three provider keys (`GOOGLE_API_KEY`, `OPENAI_API_KEY`,
`ANTHROPIC_API_KEY`) are optional; whichever are present get written into
`journal/config/journal.json`'s `env` block.

The generated config always sets `retention.raw_media` to `"keep"` — solstone's
default is day-based retention (7 days), which would sweep away this repo's
tracked fixture media on every supervisor boot. This is not overridable by
flag or env; the whole point of `make config` is configuring for fixture
preservation.

The generated config also pins `providers.generate` and `providers.cogitate`
to `"google"` with `backup: "google"` — so every provider resolution lands on
Gemini and no fallback to Anthropic or OpenAI engages, even if those keys
leak in via the process environment. This is not overridable by flag or env;
`make config` exists to configure field_journal for Google-only pipeline
validation.

The generated config is pre-onboarded (`setup.completed_at` set, localhost
trusted, no password) so the `solstone-field` sandbox boots without the
convey `/init` redirect.

## license

AGPL-3.0-only. See [LICENSE](LICENSE) for the project license.

Media files in `journal/` and fixtures in `documents/corpus/` are subject to their individual source licenses. See [ATTRIBUTION.md](ATTRIBUTION.md) for details.
