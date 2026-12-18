# Third-party code copied into this repository

This is the inventory of source files in this repository that were copied or
adapted from other projects, rather than imported as Go modules. Go module
dependencies are listed in [`THIRD_PARTY_LICENSES.txt`](../THIRD_PARTY_LICENSES.txt)
instead.

When you copy or adapt code from another project:

1. Keep the upstream copyright and licence notice at the top of the file, and
   link to the upstream file.
2. Add a row to the table below with the upstream repository, path and commit.
3. If the upstream project requires attribution beyond the file header, add
   it to [`NOTICE`](../NOTICE).

| File | Upstream repository | Upstream path | Upstream commit | Licence | Added here |
|------|---------------------|---------------|-----------------|---------|------------|
| [`core/pkg/storage/s3storage.go`](../core/pkg/storage/s3storage.go) | [thanos-io/thanos](https://github.com/thanos-io/thanos) | `pkg/objstore/s3/s3.go` | [`7e9958d0`](https://github.com/thanos-io/thanos/blob/7e9958d061818446fa36e2e0e800744dd0522674/pkg/objstore/s3/s3.go) (2021-03-26) | Apache-2.0, Copyright (c) The Thanos Authors | `88839cc1` (2021-11-15), as `pkg/storage/s3storage.go` |
| [`core/pkg/storage/gcsstorage.go`](../core/pkg/storage/gcsstorage.go) | [thanos-io/thanos](https://github.com/thanos-io/thanos) | `pkg/objstore/gcs/gcs.go` | TODO(maintainer): unknown | Apache-2.0, Copyright (c) The Thanos Authors | `f6ae344e` (2022-05-23), as `pkg/storage/gcsstorage.go` |
| [`core/pkg/storage/azurestorage.go`](../core/pkg/storage/azurestorage.go) | [thanos-io/objstore](https://github.com/thanos-io/objstore) | `providers/azure/azure.go` | TODO(maintainer): unknown | Apache-2.0, Copyright (c) The Thanos Authors | `1254a282` (2022-05-24), as `pkg/storage/azurestorage.go` |
| [`core/pkg/storage/prefixedbucketstorage.go`](../core/pkg/storage/prefixedbucketstorage.go) (partial) | [thanos-io/objstore](https://github.com/thanos-io/objstore) | `prefixed_bucket.go` | [`3a301b8a`](https://github.com/thanos-io/objstore/blob/3a301b8a4251aa05bf31402b1b83d5562cc99d93/prefixed_bucket.go) (2022-07-08) | Apache-2.0, Copyright (c) The Thanos Authors | `d8244fd1` (2023-01-27), as `pkg/storage/prefixedbucketstorage.go` |
| [`core/pkg/nodestats/nodestats.go`](../core/pkg/nodestats/nodestats.go) (`NodeAddress` only) | [kubernetes/kubernetes](https://github.com/kubernetes/kubernetes) | `pkg/util/node` | TODO(maintainer): unknown | Apache-2.0, Copyright The Kubernetes Authors | `a2c287d4` (2025-05-29), as `core/pkg/nodestats/nodestats.go` |

"Upstream commit" is the upstream commit that produced the version of the file
that was copied, found by comparing the first version here with the upstream
history of the file.

"Added here" is the first commit that has the file in this repository's
history, with the path it had at the time.
