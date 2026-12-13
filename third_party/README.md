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
| [`core/pkg/storage/s3storage.go`](../core/pkg/storage/s3storage.go) | [thanos-io/thanos](https://github.com/thanos-io/thanos) | `pkg/objstore/s3/s3.go` | TODO(maintainer): unknown | Apache-2.0, Copyright (c) The Thanos Authors | `88839cc1` (2021-11-15), as `pkg/storage/s3storage.go` |
| [`core/pkg/storage/gcsstorage.go`](../core/pkg/storage/gcsstorage.go) | [thanos-io/thanos](https://github.com/thanos-io/thanos) | `pkg/objstore/gcs/gcs.go` | TODO(maintainer): unknown | Apache-2.0, Copyright (c) The Thanos Authors | `f6ae344e` (2022-05-23), as `pkg/storage/gcsstorage.go` |
| [`core/pkg/storage/azurestorage.go`](../core/pkg/storage/azurestorage.go) | [thanos-io/objstore](https://github.com/thanos-io/objstore) | `providers/azure/azure.go` | TODO(maintainer): unknown | Apache-2.0, Copyright (c) The Thanos Authors | `1254a282` (2022-05-24), as `pkg/storage/azurestorage.go` |
| [`core/pkg/storage/prefixedbucketstorage.go`](../core/pkg/storage/prefixedbucketstorage.go) (partial) | [thanos-io/objstore](https://github.com/thanos-io/objstore) | `prefixed_bucket.go` | TODO(maintainer): unknown | Apache-2.0, Copyright (c) The Thanos Authors | `d8244fd1` (2023-01-27), as `pkg/storage/prefixedbucketstorage.go` |
| [`core/pkg/nodestats/nodestats.go`](../core/pkg/nodestats/nodestats.go) (`NodeAddress` only) | [kubernetes/kubernetes](https://github.com/kubernetes/kubernetes) | `pkg/util/node` | TODO(maintainer): unknown | Apache-2.0, Copyright The Kubernetes Authors | TODO(maintainer): unknown |

"Added here" is the first commit that has the file in this repository's
history, with the path it had at the time.
