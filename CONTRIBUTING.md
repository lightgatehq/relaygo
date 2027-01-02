# Contributing

Bug reports, fixes and improvements are welcome.

## Propose a change

1. For anything larger than a small fix, open an issue first and describe the
   problem. It saves you from building something we cannot accept.
2. Fork the repo, branch from `main`, and keep the change to one topic.
3. Add or update tests. For a bug, include a test that fails without the fix.
4. Run the checks:

   ```sh
   make build
   make lint
   make test   # set RELAY_TEST_DATABASE_URL to a throwaway TimescaleDB database
               # to include the database tests
   ```

5. Open a pull request against `main` that says what changes, why, and how you
   tested it.

Database migrations are append-only. Add a new file in `migrations/` numbered
after the last one, and never edit, rename or renumber an existing file.

Protocol decoding lives in the adapter packages under `internal/lidapters`;
decoder changes are pull requests against this repository like any other.

## What happens next

A maintainer reviews every pull request. This software reports financial
positions, so changes are also proven against real ledger data before release.
That can take a while after the review is done, and we may ask for changes along
the way. Merged pull requests keep your authorship.

Contributions are licensed under [Apache-2.0](LICENSE), like the rest of the repo.

## Report a security problem

Do not open a public issue or pull request. Use GitHub's private vulnerability
reporting: open the
[Security tab](https://github.com/lightgatehq/relaygo/security) and choose
**Report a vulnerability**. Include the affected version or commit, the impact,
and steps to reproduce. Please keep the details private until a fix is released.
