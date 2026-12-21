# intake-esm development setup

intake-esm is an intake plugin that reads Earth System Model catalogs (a JSON
spec plus a CSV or parquet table of assets), searches them, and loads the matching
netCDF/Zarr/kerchunk assets into xarray datasets.

## Setup

Development environments are managed with conda, the same way CI does it (see
`.github/workflows/ci.yaml`):

```bash
conda env update -f ci/environment.yml
conda activate intake-esm-dev
python -m pip install -e . --no-deps
```

Both pandas 2 and pandas 3 are allowed, and they differ in string dtypes and null
handling, so check which version is installed when a test fails.

## Run tests

```bash
python -m pytest -n auto  # All tests in parallel
python -m pytest --no-cov tests/test_search.py  # Specific file, without coverage
python -m pytest -m "not network"  # Skip tests marked as needing a network
```

Not every test that uses the network is marked: some in `test_cat.py` and
`test_core.py` also read remote catalogs or OPeNDAP data.

Catalog fixtures are in `tests/sample-catalogs/`, with their paths defined in
`tests/utils.py`. Reuse those before adding new ones.

## Linting

```bash
pre-commit run --all-files  # ruff (lint + format), prettier and other checks
```

Strings use single quotes and lines are up to 100 characters. There is no type
checking step in CI.

## Code layout

- `intake_esm/core.py`: `esm_datastore`, the main user-facing class
- `intake_esm/cat.py`: pydantic models for the catalog spec, plus load/save/search
- `intake_esm/_search.py`: search implementation
- `intake_esm/iodrivers.py`: catalog readers and writers, and `FramesModel`, which
  holds the pandas, polars and lazy polars versions of the catalog table
- `intake_esm/source.py`: opens and combines assets into xarray datasets
- `intake_esm/derived.py`: derived variable registry

## Code Style Guidelines

### Import Organization

- **Always place imports at the top of the file** in the standard import section
- Never add imports inside functions or nested scopes unless there's a specific
  reason (e.g., circular import avoidance, optional dependencies in TYPE_CHECKING)
- Group imports following PEP 8 conventions (ruff enforces the ordering):
  1. Standard library imports
  2. Related third-party imports
  3. Local application/library specific imports

### Type hints

- Always add type hints to every function and method you create or edit,
  including tests (`-> None`), fixtures and helpers

## CI

- Tests run on every Python version in the matrix in `.github/workflows/ci.yaml`
- The `upstream-dev` job tests against development versions of intake and xarray, so
  it can fail for reasons unrelated to your change

## GitHub Interaction Guidelines

- Follow the AI policy in `CONTRIBUTING.md` ("Using AI tools")
- **NEVER impersonate the user on GitHub.** Put all text you write for a PR
  description, issue, comment or review inside a `<details>` block, with your model
  name as the summary:

  ```markdown
  <details>
  <summary>Claude Opus 5.5</summary>

  Your text here, with a blank line before and after it.

  </details>
  ```

- Never write outside that block, except for template headings, the `Prompt:` label and
  the bot statement below. The space above it is for the user's own words, so otherwise
  leave it empty or use their exact text. The only exception is if the user asks for
  help wording something or is using voice to text: then you can tidy up what they said,
  but keep their meaning and don't add points of your own.
- You can use the user's prompt as the human description. Quote it word for word above
  the block, leaving out anything private:

  ```markdown
  Prompt:

  > The user's prompt here
  ```

- If you are acting autonomously (e.g. as an OpenClaw bot), start with this
  statement, above the block so it is visible: "I am an OpenClaw bot acting on behalf
  of @username. Their request was: _"their request"_". Quote the request accurately,
  but leave out anything private.
- Never tick the "A human has reviewed this diff" checkbox unless the user has told
  you that they have reviewed it
- Never create issues or pull requests on `intake/intake-esm` unless explicitly
  instructed
- Never post "update" messages, progress reports, or explanatory comments on
  GitHub issues/PRs unless specifically instructed
- Don't comment on an issue just to announce that you are working on it or will
  open a PR
- **Never open a PR without human interaction.** First ask the user to summarise the
  changes in their own words, then wait for their reply, however long it takes. This
  applies to autonomous agents too, and being told to open a PR up front doesn't
  replace the summary. A prompt that already describes the changes does count. If you
  can't reach a human, don't open the PR.
- Put the user's summary under "Change Summary" in the PR description, above your
  `<details>` block. Don't write the summary for them or offer one to approve.
- When opening a PR, fill in `.github/pull_request_template.md` and link the
  related issue
- When creating commits, always include a co-authorship trailer for the tool,
  e.g. `Co-authored-by: Claude <noreply@anthropic.com>`
