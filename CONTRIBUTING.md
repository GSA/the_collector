# Contributing to The Collector

This guide is for human contributors — please read it before opening your first
pull request. If you are configuring a coding agent, point it at
[AGENTS.md](AGENTS.md) and [`docs/design/architecture.md`](docs/design/architecture.md)
instead.

We welcome changes that leave The Collector easier to understand, safer to
operate, and strictly faithful to its read-only provenance contract.

Our central quality standard is **durability**. A capable engineer should be
able to understand what changed, why it changed, which invariants matter, and
how the behavior is protected using only the repository's lasting artifacts.
They should not need the original agent session, temporary planning documents,
task identifiers, review-job identifiers, machine-specific paths, or private
context.

## Core invariants

- **Read-only external connectors**: Connectors observe upstream sources; they
  never mutate, upload to, relabel, or delete upstream records.
- **Honest provenance (`collector.receipt/v1`)**: Never guess or fabricate an
  `upstream_version` or remote identity from a local filename. When a connector
  has no authoritative upstream version (such as local dropbox or `.eml` files),
  record `upstream_version: null`.
- **Private content-addressed storage**: Retained buckets store raw bytes by
  SHA-256 with `0700`/`0600` permissions and refuse paths tracked by Git unless
  explicitly outside a repository or ignored.
- **Public-repository hygiene**: Keep this repository free of private project
  names, customer data, controlled or non-public information, internal URLs,
  credentials, and absolute machine paths; use synthetic fixtures only.

## Repository model

Deliver changes on feature branches through pull requests against `main`; never
push directly to `main`.

## Before opening a PR

Run the linter and the full stdlib test suite at most once under Python 3.14+:

```bash
python3 -m pip install -e .
ruff check src tests
python3 -X dev -W error::ResourceWarning -m unittest discover -s tests -p 'test_*.py' -v
```

## Review locally with roborev

Before opening a pull request, run one whole-branch review:

```bash
roborev review --branch --wait --min-severity medium
```

Confirm presence, reachability, and scope before changing code; fix legitimate
defects in additive commits and explain inapplicable findings in the pull
request conversation.

## AI-assisted contributions

AI-assisted work is welcome and meets the same standard as any other.

- End the pull request description with `Model used:` and the model name.
- Add a `Co-authored-by:` trailer for the tool to each commit it wrote, and to
  the end of the pull request description.
- You are responsible for the change. Be ready to explain any line of it in
  review.

## Public domain (CC0 1.0)

This project is in the public domain within the United States, and copyright
and related rights in the work worldwide are waived through the
[CC0 1.0 Universal public domain dedication](LICENSE.md).

All contributions to this project will be released under the CC0 dedication. By
submitting a pull request or issue, you agree to comply with this waiver of
copyright interest and adhere to the
[GSA Code of Conduct](https://github.com/GSA/open-source-policy/blob/master/CODE_OF_CONDUCT.md).
