# Releasing

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

Update the version in `package.json` and the lockfile. Run the release checks
from a clean checkout of the release commit.

```sh
npm ci
npm run lint
npm test
npm run check:package
```

Confirm that the required Kafka and Schema Registry versions are available
on npm. Use npm CLI 11.15 or later to pack and stage Tableflow.

```sh
archive=$(npm pack --silent) && npm stage publish "./$archive" --access public
```

Open **Staged Packages** in your npm account. Check the version and checksum,
then approve the package with two-factor authentication. Verify the published
version with `npm view tableflow version`.

Publish GitHub release notes separately using the matching `v<version>` tag.
