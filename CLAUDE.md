# flood_scripts

## Commands

Use the Poetry venv interpreter (`.venv/bin/python`, 3.11); the system `python3` is 3.9 without the deps.

- Install: `poetry install`
- Build: none (scripts, not a package). Syntax check: `git ls-files '*.py' | xargs .venv/bin/python -m py_compile`
- Typecheck / lint / format: none configured. Do not run Black on whole files: most of the code is not Black-formatted.
- All unit tests: `.venv/bin/python -m pytest tests -q` (always pass `tests`: a bare `pytest` also collects `sandbox/`, which fails without JBA credentials and local rasters)
- One file: `.venv/bin/python -m pytest tests/test_grid.py -q`
- One test: `.venv/bin/python -m pytest tests/test_grid.py::test_trigger_band_threshold -q`
- Integration tests: none. Real JBA SFTP runs (`scripts/pipeline.py`, `events/jba_fetch.py`) read `JBA_*` credentials from `.env`.

Before opening or updating a PR, run /code-review on the diff and fix correctness findings; skip style.

## Knowledge graph

After large refactors, renames or moved modules, update the knowledge graph before relying on it (`graphify update .`, no LLM cost).

Use the knowledge graph for architecture, cross-module paths and rationale (why things are the way they are). Use the LSP tool and the compiler for definitions, references and whether code builds. If the graph and the code disagree, trust the code and tell me the graph is stale.
