# Independent CSI releases

Push a signed `csi-X.Y.Z` or `csi-X.Y.Z-prerelease` tag to run the CSI Release
workflow. The workflow runs the complete pull-request checks before publishing
`kadalu-csi:X.Y.Z` for amd64 and arm64. Operator and server image versions remain
independent.

The builder reference in `extras/csi-release-builder.json` identifies an existing
immutable image and its source revision. Release validation compares the builder
Dockerfile and locked requirements with that revision and verifies image
provenance. A changed builder requires a matching published pin.

Publication preserves an existing version when its source revision matches the
tagged source. Ambiguous registry errors stop publication. The final check
verifies both architectures, source labels, and anonymous image access.

Deploy the resulting image digest through the normal configuration workflow.
Rotate clients through the operator's approved node maintenance policy so their
published volumes are unmounted before replacement.
