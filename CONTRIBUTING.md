# Contributing

Thanks for your interest! Open an issue to describe larger changes before spending time on implementation. Small fixes and documentation improvements are welcome.

1. Fork the repository and create a descriptive branch.
2. Make the smallest useful change. Keep the standard-library-only design unless discussed first.
3. Add tests for behavior changes; use synthetic data and do not commit ledger files, secrets or private data.
4. Run `python -m unittest discover -s tests -v` from the root with Python 3.10+.
5. Open a pull request with the problem, approach, evidence from tests, and relevant trade-offs.

By contributing, you agree that your contribution is available under the repository's MIT license. Please follow our [Code of Conduct](CODE_OF_CONDUCT.md).
