# Contributing

Thank you for helping make upper/db better. Your reports and ideas shape every release, and you can contribute in several ways:

- **Report a bug.** A clear report is the most valuable contribution you can make.
- **Propose a fix or an improvement.** Describe it in words, and the maintainers write the change.
- **Report a security problem.** Tell me privately, so it can be fixed before it is disclosed.

## Report a bug

1. Search the [open and closed issues](https://github.com/upper/db/issues?q=is%3Aissue). If an issue already describes your problem, add what is new in a comment.
2. Check that the problem happens with the latest release. In your module, run `go list -m github.com/upper/db/v4` to see which version you use. The [changelog](CHANGELOG.md) lists the changes between versions.
3. [Open a new issue](https://github.com/upper/db/issues/new). Issues are public, so remove passwords, connection strings and private data from everything you paste, including error messages and logs. Include:
   - what you expected and what happened, including the complete error message;
   - the upper/db version, your Go version (`go version`) and your operating system;
   - the adapter (for example `postgresql` or `mongo`), the database server and its version;
   - the steps to reproduce the problem;
   - a small, complete Go program that shows the problem, if you can make one.

A clear way to reproduce the problem helps most, so a short program that fails is often all I need.

## Propose a fix or an improvement

Open an issue, or comment on the issue for the bug, and describe the change in words: where the problem is, what you think should change and why. A clear description and a way to reproduce the problem are worth more than a complete patch.

You can run the test suite to check your idea first. From the repository root:

```sh
make test-unit         # all packages; SQLite and QL need no external services
make test-integration  # all external databases; needs Docker and Python
```

To test one database version, set `TARGET`, for example `TARGET=postgresql-17 make test-integration`. [tests/README.md](tests/README.md) explains the requirements, the supported targets and how to run a single test.

## Report a security problem

Please do not open a public issue. Use [Report a vulnerability](https://github.com/upper/db/security/advisories/new) on the repository's Security tab, and include the affected versions, the impact and the steps to reproduce.

## How changes are made

The maintainers write every change to the code, so I do not merge pull requests from outside the project. I maintain upper/db with the help of AI agents, and any text or code in a pull request might carry harmful instructions. To protect the people who rely on this code, I read every report myself and the fix is written on the maintainers' side. This is not a judgment on your work, and a finished patch is not needed: your description of the problem and the fix is what I use.

You are always free to fork the project. The [license](LICENSE) has not changed.

Thank you for contributing.
