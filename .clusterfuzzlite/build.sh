#!/bin/bash -eu
# Builds the native Go fuzz targets as libFuzzer binaries for ClusterFuzzLite.
# Each line names the package, the fuzz function and the binary to build.

# go.mod can require a newer Go than the base image has. The go command then downloads
# that toolchain into the module cache, where the fuzz build tool cannot overlay files.
# Copy the selected toolchain out of the module cache and use it directly.
goroot="$(cd "$SRC/opencost" && go env GOROOT)"
case "$goroot" in
  "$(go env GOMODCACHE)"/*)
    toolchain="$(mktemp -d)/go"
    cp -r "$goroot" "$toolchain"
    export PATH="$toolchain/bin:$PATH" GOTOOLCHAIN=local
    ;;
esac

cd "$SRC/opencost/core"
compile_native_go_fuzzer_v2 github.com/opencost/opencost/core/pkg/filter/ast FuzzLex filter_lex
compile_native_go_fuzzer_v2 github.com/opencost/opencost/core/pkg/filter/ast FuzzParse filter_parse
compile_native_go_fuzzer_v2 github.com/opencost/opencost/core/pkg/util/timeutil FuzzParseDuration parse_duration
compile_native_go_fuzzer_v2 github.com/opencost/opencost/core/pkg/util/timeutil FuzzParseUTCOffset parse_utc_offset
compile_native_go_fuzzer_v2 github.com/opencost/opencost/core/pkg/opencost FuzzParseWindowFixedNow parse_window
compile_native_go_fuzzer_v2 github.com/opencost/opencost/core/pkg/opencost FuzzParseWindowOffsetString parse_window_offset

cd "$SRC/opencost"
compile_native_go_fuzzer_v2 github.com/opencost/opencost/pkg/cloud/azure FuzzAzureBillingExportCSV azure_billing_export_csv
compile_native_go_fuzzer_v2 github.com/opencost/opencost/pkg/cloud/azure FuzzAzureBillingRowJSON azure_billing_row_json
compile_native_go_fuzzer_v2 github.com/opencost/opencost/pkg/cloud/azure FuzzAzurePriceSheetCSV azure_price_sheet_csv
compile_native_go_fuzzer_v2 github.com/opencost/opencost/pkg/cloud/aws FuzzS3SelectCURCSV aws_s3_select_cur_csv
compile_native_go_fuzzer_v2 github.com/opencost/opencost/pkg/cloud/aws FuzzAthenaRowResourceTags aws_athena_row_resource_tags
compile_native_go_fuzzer_v2 github.com/opencost/opencost/pkg/cloud/gcp FuzzBigQueryCloudCostRow gcp_bigquery_cloud_cost_row
