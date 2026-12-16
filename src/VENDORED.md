# Vendored code

Copied, not depended on. No path or git dependency on a sibling repository (LLD §3.1, §3.3).

| Here | Source | Commit | State of the source |
|---|---|---|---|
| `src/ingestion/corpusscope/` | `llm-retrieval-generation`, `src/rag/corpusscope/` | `7fbd2fc` (branch `fix/rp-retest-batch-1`) | **unmerged** local branch of R&G (LLD rev 2.200) |
| `src/langconfig/` | `llm-retrieval-generation`, `src/langconfig/` | `7fbd2fc` | **unmerged**; English only |

Only change made: the import path `rag.corpusscope` became `ingestion.corpusscope`. Re-copy and re-check when R&G merges.
