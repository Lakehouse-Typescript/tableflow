# Releasing

Configure the package's npm trusted publisher for this repository and the
`release.yml` workflow. The workflow uses GitHub Actions OIDC to publish with
provenance.

Update the package version and changelog, then publish a GitHub release with a
matching `v<version>` tag. The release workflow checks the tag, runs lint and
tests, builds the package, and publishes it to npm. Review the workflow result
and the published package before announcing the release.
