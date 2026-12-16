# Releasing

Configure npm trusted publishing for this repository once:

```sh
npm exec --yes --package=npm@latest -- npm trust github tableflow \
  --repository Lakehouse-Typescript/tableflow \
  --file release.yml \
  --allow-publish
```

This connects the package to the `release.yml` GitHub Actions workflow through
OIDC. npm creates a provenance statement for each automated publish.

Update the package version and changelog, run the release checks, and publish a
GitHub release with the matching `v<version>` tag. The release workflow verifies
the tag, runs lint and tests, builds the package, and publishes it to npm. Check
the workflow and published package after each release.
