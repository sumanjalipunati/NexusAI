# WP8 | Local documentation search and grounded answers

## Run from the repository root

Use Python 3.13 as tested. The offline commands use only the standard library.

On Windows, create the isolated environment once with
`py -3.13 -m venv .venv-wp8`. Use `.\.venv-wp8\Scripts\python.exe`
in place of `python` below to avoid changing your default interpreter.

~~~powershell
python -m src.rag build
python -m src.rag search "What is the Kafka dead letter topic name?" -k 2
python -m src.rag ask "What is the failure rate for edition 1?"
python -m src.rag ask "What is the operational reference failure rate?"
python -m unittest discover -s tests/rag -v
~~~

The two rate questions should return 3.29% and 3.39% respectively. Follow
the numbered file and line references to verify the evidence. The first
answer uses the published batch. The second uses operational observations.
The reporting definitions in docs/reporting-definitions.md are a manually
maintained summary. Review them against the cited WP7 evidence when releases change.

## How retrieval works

1. src/rag/index.py reads an explicit list of 11 Markdown files. It keeps
   paragraph boundaries, individual table rows and source line ranges,
   skips fenced code and uses headings and parent folders for context.
2. Each passage becomes a sparse vector. Repeated terms receive logarithmic
   weights and common terms receive less weight through inverse document
   frequency. The builder replaces data/reports/wp8/index.json atomically.
   This generated cache is local and ignored by Git. Rebuild after source
   changes. A content digest detects stale documents.
3. Search compares normalized vectors by dot product. The final score
   averages cosine similarity and the fraction of unique query terms
   matched. Explicit edition numbers must appear in the passage itself.
   Scores rank evidence and do not estimate factual confidence.
4. Ask returns the leading passage verbatim by default. Weak matches below
   0.45 abstain. Search can still show lower-ranked candidates for review.
   A quotation may be relevant without fully answering the question.

## Optional local generation

With an independently installed local Ollama server and an already available
model, use its name in the following command.

~~~powershell
python -m src.rag ask "What is the failure rate for edition 1?" --model qwen2.5:3b
~~~

Only this option posts the question and retrieved excerpts to the loopback
endpoint 127.0.0.1:11434/api/generate. Use a trusted local model. No model is
downloaded by the CLI. A missing server produces an error. The model must
return a JSON answer, source number and exact supporting quote. The adapter
rejects invalid source references, missing excerpts and unsupported numeric
values. These checks cannot prove that the prose follows from the quote.
Review the original evidence before relying on an answer.

## Verification and boundaries

The focused tests check eight expected leading answers, four abstentions,
source line accuracy, code exclusion, rebuilds, stale sources and simulated
model responses. These are development examples, not an independent benchmark.
Local verification used Ollama 0.40.26 and qwen2.5:3b (357c53fb659c).
An initial prompt produced a placeholder answer. After switching to structured
output, both rate questions returned the expected percentages and matching
quotes. Edition 999 was declined before model invocation. Repeat these three
checks when changing models.

The index uses English lexical matching and a linear scan. Synonyms, negation
and ambiguous populations can produce poor results. Only index trusted local
documentation. There is no live telemetry, SQL execution or production service.
WP9 covers SQL integration.

## Optional dense and hybrid search

Start Docker Desktop and Ollama. From the project root in PowerShell, use
the isolated environment described above. The password command creates a
new file only if absent. Keep it with the local volume, out of source control.

~~~powershell
$python = ".\.venv-wp8\Scripts\python.exe"
& $python -m pip install -r requirements-wp8.txt
if (!(Test-Path .env.wp8)) {
    & $python -c "import secrets;open('.env.wp8','x').write('WP8_PASSWORD='+secrets.token_hex(32))"
}
docker compose --env-file .env.wp8 -f docker-compose.wp8.yml up -d --wait
ollama pull nomic-embed-text
& $python -m src.rag build --dense
& $python -m src.rag search "How do I convert torque and rpm to shaft output?" --mode dense
& $python -m src.rag ask "What is the failure rate for edition 1?" --mode hybrid --model qwen2.5:3b
& $python -m src.rag.evaluate
~~~

PostgreSQL 17 with pgvector runs on 127.0.0.1 port 15432 in the separate
nexusai-wp8 Compose project. Its named volume persists across container
restarts. The local demo uses the database owner. Separate the writer and
reader privileges before any shared deployment. Stop this database with
`docker compose --env-file .env.wp8 -f docker-compose.wp8.yml stop`.

Nomic receives document headings and passages in batches of 16, with
search_document and search_query prefixes. Each 768-dimensional vector
is stored by passage position. A snapshot key binds the ordered corpus,
index version and embedding model digest. Run build --dense after changes.
A failed database refresh rolls back. The separate JSON file may already have
advanced, in which case retrieval refuses to mix versions. Rerunning the
build with an unchanged snapshot skips embedding.

PostgreSQL computes exact cosine similarity over the small snapshot.
Hybrid ranking blends 60% lexical and 40% semantic score for lexical hits.
Semantic-only candidates require similarity of at least 0.55 and receive
68% of their similarity as a score. These are experimental weights.
Generation uses passages within 0.15 of the leading score. Percentage
questions require a percentage in the returned quote. A cited quote can
still be misinterpreted by the model.

## WP8.8–10 evaluation and recovery

After building the dense index, use the same WP8 interpreter for these checks.

~~~powershell
& $python -m src.rag.benchmark
& $python -m src.rag.recovery
& $python -m src.rag.live_check
~~~

The benchmark writes per-question ranks and timings to
`data/reports/wp8/evaluation.json`. The recovery drill uses a session-local
temporary table. The live checks expect Qwen 2.5 3B to be installed in
Ollama. Review the [54-question evaluation and verification record](verification/wp8-results.md)
before interpreting the smaller smoke comparison below.

## Original 12-question smoke comparison

The evaluation checks for an expected substring in the first result and
in any of the first three results. The 12 development prompts include
eight original examples and four additional phrasings. This measures
retrieval only. It cannot establish factual accuracy or generalization.

| Mode | First result | Top three |
|---|---:|---:|
| Sparse | 12/12 | 12/12 |
| Dense | 9/12 | 11/12 |
| Hybrid | 11/12 | 12/12 |

The evaluated build contained 703 passages across 11 files. Sparse remains
the default. In an initial hybrid run Qwen returned the edition number as
the rate. After narrowing evidence and checking percentage support, a live
repeat returned 3.29% with a matching quote. The unrelated capital-of-France
question was declined. All 20 focused unit tests passed.
