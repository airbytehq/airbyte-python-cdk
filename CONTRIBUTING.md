# Contributing

Thank you for your interest in contributing to the Airbyte Python CDK!

## GitHub Actions

When changing an action reference, run `gh actions-lock --no-narrow` and commit the updated lockfile with the workflow. See [Pinning GitHub Actions](docs/CONTRIBUTING.md#pinning-github-actions) for setup and pinning rules.

## 🚀 Releasing

This project uses [`semantic-pr-release-drafter`](https://github.com/aaronsteers/semantic-pr-release-drafter) for automated release management. To release, simply click "`Edit`" on the latest release draft from the [releases page](https://github.com/airbytehq/airbyte-python-cdk/releases), and then click "`Publish release`". This publish operation will trigger all necessary downstream publish operations.

ℹ️ For more detailed instructions, please see the [Releasing Guide](https://github.com/aaronsteers/semantic-pr-release-drafter/blob/main/docs/releasing.md).
