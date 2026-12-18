# OpenVEX statements

This directory holds [OpenVEX](https://openvex.dev) statements for scanner
findings in third-party components of OpenCost release images that do not
affect OpenCost, for example because the affected code is never called.

For each tagged release, the `publish-vex` job of
`.github/workflows/build-and-publish-release.yml` merges the statements from
every `*.openvex.json` file in this directory into one document,
`opencost-X.Y.Z.openvex.json`, and attaches it to the GitHub release. In that
document each statement names the release image by digest (the multi-arch
index and each platform image) as its product, and keeps the statement's
subcomponents, such as the affected Go module. When there are no statements,
nothing is published.

<!-- TODO(maintainer): decide which scanner findings get a statement, and add them here. -->

## Adding a statement

Add one file per finding, named after its identifier, for example
`CVE-YYYY-NNNNN.openvex.json`. [vexctl](https://github.com/openvex/vexctl) can
write it:

```bash
vexctl create \
  --author "OpenCost" \
  --product "pkg:oci/opencost?repository_url=ghcr.io/opencost/opencost" \
  --subcomponents "pkg:golang/example.com/module@v1.2.3" \
  --vuln CVE-YYYY-NNNNN \
  --status not_affected \
  --justification vulnerable_code_not_in_execute_path \
  --impact-statement "Explain why OpenCost is not affected." \
  --file .vex/CVE-YYYY-NNNNN.openvex.json
```

The product in the file is replaced at release time, so any image purl will
do. Use the `status`, `justification` and `impact_statement` values defined by
the [OpenVEX specification](https://github.com/openvex/spec/blob/main/OPENVEX-SPEC.md).

Remove the file once a release no longer contains the affected component.
