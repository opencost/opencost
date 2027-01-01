package main

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

const (
	testCore        = "github.com/opencost/opencost/core"
	testMainVersion = "v0.0.0-20261213015152-04b8a7531888"
)

var (
	testBinarySHA256 = strings.Repeat("ab", 32)
	testH1Bytes      = func() []byte {
		b := make([]byte, 32)
		for i := range b {
			b[i] = byte(i)
		}
		return b
	}()
	testH1 = "h1:" + base64.StdEncoding.EncodeToString(testH1Bytes)
)

func purlRef(locator string) object {
	return object{
		"referenceCategory": "PACKAGE-MANAGER",
		"referenceType":     "purl",
		"referenceLocator":  locator,
	}
}

func spdxDoc(binaryCount int) object {
	var packages []any
	for i := 0; i < binaryCount; i++ {
		packages = append(packages, object{
			"name":                  "opencost",
			"primaryPackagePurpose": "FILE",
			"checksums": []any{
				object{"algorithm": "SHA1", "checksumValue": "00"},
				object{"algorithm": "SHA256", "checksumValue": "from-syft"},
			},
		})
	}
	packages = append(packages,
		object{
			"name":         mainModule,
			"versionInfo":  testMainVersion,
			"externalRefs": []any{purlRef("pkg:golang/" + mainModule + "@" + testMainVersion)},
		},
		object{
			"name":         testCore,
			"versionInfo":  "UNKNOWN",
			"externalRefs": []any{purlRef("pkg:golang/" + testCore)},
		},
		object{
			"name":         "github.com/aws/aws-sdk-go-v2",
			"versionInfo":  "v1.41.0",
			"externalRefs": []any{purlRef("pkg:golang/github.com/aws/aws-sdk-go-v2@v1.41.0")},
		},
		object{
			"name":         "k8s.io/api",
			"versionInfo":  "v0.35.0",
			"externalRefs": []any{purlRef("pkg:golang/k8s.io/api@v0.35.0")},
		},
		object{"name": "no-purl", "versionInfo": "1"},
	)
	return object{
		"creationInfo":      object{"creators": []any{"Organization: Anchore, Inc", "Tool: syft-1.57.2"}},
		"documentNamespace": "https://anchore.com/syft/file/opencost",
		"packages":          packages,
	}
}

func cycloneDXBOM() object {
	return object{
		"metadata": object{"component": object{"type": "file", "name": "opencost", "version": "x"}},
		"components": []any{
			object{"name": mainModule, "version": testMainVersion, "purl": "pkg:golang/" + mainModule + "@" + testMainVersion},
			object{"name": testCore, "version": "UNKNOWN", "purl": "pkg:golang/" + testCore + "?type=module"},
			object{
				"name":       "github.com/aws/aws-sdk-go-v2",
				"version":    "v1.41.0",
				"purl":       "pkg:golang/github.com/aws/aws-sdk-go-v2@v1.41.0",
				"properties": []any{object{"name": h1DigestProperty, "value": testH1}},
			},
			object{
				"name":       "k8s.io/api",
				"version":    "v0.35.0",
				"purl":       "pkg:golang/k8s.io/api@v0.35.0",
				"hashes":     []any{object{"alg": "SHA-256", "content": "kept"}},
				"properties": []any{object{"name": h1DigestProperty, "value": testH1}},
			},
			object{"name": "no-purl", "version": "1"},
		},
	}
}

// byName indexes the objects in a JSON array by their "name".
func byName(t *testing.T, v any) map[string]object {
	t.Helper()
	out := map[string]object{}
	for _, o := range objects(v) {
		out[str(o, "name")] = o
	}
	return out
}

func assertEqual(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %#v, want %#v", what, got, want)
	}
}

func assertMissing(t *testing.T, o object, key string) {
	t.Helper()
	if v, ok := o[key]; ok {
		t.Errorf("%q = %#v, want no such key", key, v)
	}
}

func TestWithVersionAddsVersion(t *testing.T) {
	for purl, want := range map[string]string{
		"pkg:golang/example.com/m":                     "pkg:golang/example.com/m@v1.0.0",
		"pkg:golang/example.com/m?type=module":         "pkg:golang/example.com/m@v1.0.0?type=module",
		"pkg:golang/example.com/m#sub/dir":             "pkg:golang/example.com/m@v1.0.0#sub/dir",
		"pkg:golang/example.com/m?type=module#sub/dir": "pkg:golang/example.com/m@v1.0.0?type=module#sub/dir",
	} {
		if got := withVersion(purl, "v1.0.0"); got != want {
			t.Errorf("withVersion(%q) = %q, want %q", purl, got, want)
		}
	}
}

func TestWithVersionKeepsExistingVersion(t *testing.T) {
	for _, purl := range []string{
		"pkg:golang/example.com/m@v0.1.0",
		"pkg:golang/example.com/m@v0.1.0?type=module",
		"pkg:golang/example.com/m@v0.1.0#sub",
		"pkg:golang/example.com/m@v0.1.0?type=module#sub",
	} {
		if got := withVersion(purl, "v1.0.0"); got != purl {
			t.Errorf("withVersion(%q) = %q, want it unchanged", purl, got)
		}
	}
}

func TestGoModulePath(t *testing.T) {
	for purl, want := range map[string]string{
		"pkg:golang/k8s.io/api@v0.35.0":                   "k8s.io/api",
		"pkg:golang/example.com/m?type=module#sub":        "example.com/m",
		"pkg:golang/example.com/m#sub@x":                  "example.com/m",
		"pkg:golang/github.com/opencost/opencost/core@v1": testCore,
	} {
		got, ok := goModulePath(purl)
		if !ok || got != want {
			t.Errorf("goModulePath(%q) = %q, %v, want %q, true", purl, got, ok, want)
		}
	}
	for _, purl := range []string{"", "pkg:npm/left-pad@1.0.0", "pkg:golang/", "pkg:golang/@v1"} {
		if got, ok := goModulePath(purl); ok {
			t.Errorf("goModulePath(%q) = %q, true, want false", purl, got)
		}
	}
}

func TestSupplierOf(t *testing.T) {
	for path, want := range map[string]string{
		testCore:                       "OpenCost",
		"github.com/opencost/opencost": "OpenCost",
		"stdlib":                       "golang.org",
		"github.com/aws/aws-sdk-go-v2": "github.com/aws",
		"gitlab.com/group/project":     "gitlab.com/group",
		"bitbucket.org/owner/repo":     "bitbucket.org/owner",
		"github.com":                   "github.com",
		"k8s.io/api":                   "k8s.io",
		"golang.org/x/net":             "golang.org",
	} {
		if got := supplierOf(path); got != want {
			t.Errorf("supplierOf(%q) = %q, want %q", path, got, want)
		}
	}
}

func TestH1ToSHA256(t *testing.T) {
	got, ok := h1ToSHA256(testH1)
	if !ok || got != hex.EncodeToString(testH1Bytes) {
		t.Errorf("h1ToSHA256(%q) = %q, %v, want %q, true", testH1, got, ok, hex.EncodeToString(testH1Bytes))
	}
	short := "h1:" + base64.StdEncoding.EncodeToString([]byte("short"))
	for _, h1 := range []string{"", "h2:" + testH1[3:], "h1:not base64!", short} {
		if got, ok := h1ToSHA256(h1); ok {
			t.Errorf("h1ToSHA256(%q) = %q, true, want false", h1, got)
		}
	}
}

func TestMainModuleVersion(t *testing.T) {
	components := []object{{"name": "other", "version": "v9"}, {"name": mainModule, "version": "v1"}}
	if got, ok := mainModuleVersion(components, "version"); !ok || got != "v1" {
		t.Errorf("mainModuleVersion(version) = %q, %v, want v1, true", got, ok)
	}
	packages := []object{{"name": mainModule, "versionInfo": "v2"}}
	if got, ok := mainModuleVersion(packages, "versionInfo"); !ok || got != "v2" {
		t.Errorf("mainModuleVersion(versionInfo) = %q, %v, want v2, true", got, ok)
	}
}

func TestMainModuleVersionIgnoresMissingAndUnknown(t *testing.T) {
	for _, version := range []any{nil, "", "UNKNOWN"} {
		components := []object{{"name": mainModule, "version": version}, {"name": "other", "version": "v9"}}
		if got, ok := mainModuleVersion(components, "version"); ok {
			t.Errorf("version %#v: mainModuleVersion = %q, true, want false", version, got)
		}
	}
	if got, ok := mainModuleVersion([]object{{"name": mainModule, "version": "v1"}}, "versionInfo"); ok {
		t.Errorf("wrong key: mainModuleVersion = %q, true, want false", got)
	}
}

func TestAnnotateSPDX(t *testing.T) {
	doc := spdxDoc(1)
	if err := annotateSPDX(doc, "1.2.3", "arm64", testBinarySHA256, "id"); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, "creators", child(doc, "creationInfo")["creators"], []any{"Organization: OpenCost", "Tool: syft-1.57.2"})
	assertEqual(t, "documentNamespace", doc["documentNamespace"], "https://opencost.io/spdxdocs/opencost-1.2.3-linux-arm64-id")
	pkgs := byName(t, doc["packages"])

	binary := pkgs["opencost"]
	assertEqual(t, "binary supplier", binary["supplier"], "Organization: OpenCost")
	assertEqual(t, "binary originator", binary["originator"], "Organization: OpenCost")
	assertEqual(t, "binary licenseDeclared", binary["licenseDeclared"], "Apache-2.0")
	assertEqual(t, "binary checksums", binary["checksums"], []any{
		object{"algorithm": "SHA1", "checksumValue": "00"},
		object{"algorithm": "SHA256", "checksumValue": testBinarySHA256},
	})

	core := pkgs[testCore]
	assertEqual(t, "core supplier", core["supplier"], "Organization: OpenCost")
	assertEqual(t, "core originator", core["originator"], "Organization: OpenCost")
	assertEqual(t, "core licenseDeclared", core["licenseDeclared"], "Apache-2.0")
	assertEqual(t, "core versionInfo", core["versionInfo"], testMainVersion)
	assertEqual(t, "core purl", objects(core["externalRefs"])[0]["referenceLocator"], "pkg:golang/"+testCore+"@"+testMainVersion)

	aws := pkgs["github.com/aws/aws-sdk-go-v2"]
	assertEqual(t, "aws supplier", aws["supplier"], "Organization: github.com/aws")
	assertMissing(t, aws, "originator")
	assertMissing(t, aws, "licenseDeclared")
	assertEqual(t, "aws versionInfo", aws["versionInfo"], "v1.41.0")
	assertEqual(t, "k8s supplier", pkgs["k8s.io/api"]["supplier"], "Organization: k8s.io")
	assertMissing(t, pkgs["no-purl"], "supplier")
}

func TestAnnotateSPDXRequiresExactlyOneBinaryPackage(t *testing.T) {
	for _, count := range []int{0, 2} {
		err := annotateSPDX(spdxDoc(count), "1.2.3", "amd64", testBinarySHA256, "id")
		if err == nil || !strings.Contains(err.Error(), "exactly one SPDX package") ||
			!strings.HasSuffix(err.Error(), fmt.Sprintf("found %d", count)) {
			t.Errorf("%d binary packages: err = %v, want exactly one ... found %d", count, err, count)
		}
	}
}

func TestAnnotateCycloneDX(t *testing.T) {
	bom := cycloneDXBOM()
	annotateCycloneDX(bom, "1.2.3", testBinarySHA256)
	org := object{"name": "OpenCost", "url": []any{"https://opencost.io"}}
	meta := child(bom, "metadata")
	assertEqual(t, "authors", meta["authors"], []any{object{"name": "OpenCost"}})
	assertEqual(t, "manufacturer", meta["manufacturer"], org)
	assertEqual(t, "supplier", meta["supplier"], org)
	assertEqual(t, "component", meta["component"], object{
		"type":         "application",
		"name":         "opencost",
		"version":      "1.2.3",
		"supplier":     org,
		"manufacturer": org,
		"licenses":     []any{object{"license": object{"id": "Apache-2.0"}}},
		"hashes":       []any{object{"alg": "SHA-256", "content": testBinarySHA256}},
	})
	comps := byName(t, bom["components"])

	core := comps[testCore]
	assertEqual(t, "core supplier", core["supplier"], org)
	assertEqual(t, "core licenses", core["licenses"], []any{object{"license": object{"id": "Apache-2.0"}}})
	assertEqual(t, "core version", core["version"], testMainVersion)
	assertEqual(t, "core purl", core["purl"], "pkg:golang/"+testCore+"@"+testMainVersion+"?type=module")

	aws := comps["github.com/aws/aws-sdk-go-v2"]
	assertEqual(t, "aws supplier", aws["supplier"], object{"name": "github.com/aws", "url": []any{"https://github.com/aws"}})
	assertMissing(t, aws, "licenses")
	assertEqual(t, "aws hashes", aws["hashes"], []any{object{"alg": "SHA-256", "content": hex.EncodeToString(testH1Bytes)}})

	k8s := comps["k8s.io/api"]
	assertEqual(t, "k8s supplier", k8s["supplier"], object{"name": "k8s.io", "url": []any{"https://k8s.io"}})
	assertEqual(t, "k8s hashes", k8s["hashes"], []any{object{"alg": "SHA-256", "content": "kept"}})
	assertMissing(t, comps["no-purl"], "supplier")
}

func TestCheckFileNameParts(t *testing.T) {
	for _, ok := range [][2]string{{"1.121.6", "amd64"}, {"1.2.3-rc.1+build.5", "arm64"}} {
		if err := checkFileNameParts(ok[0], ok[1]); err != nil {
			t.Errorf("checkFileNameParts(%q, %q) = %v, want nil", ok[0], ok[1], err)
		}
	}
	for _, bad := range [][2]string{
		{"", "amd64"}, {"1.2.3", ""}, {"../1.2.3", "amd64"}, {"1.2.3", "arm64/../x"},
		{"1..2", "amd64"}, {".hidden", "amd64"}, {"1.2.3 x", "amd64"}, {"-1", "amd64"},
	} {
		if err := checkFileNameParts(bad[0], bad[1]); err == nil {
			t.Errorf("checkFileNameParts(%q, %q) = nil, want an error", bad[0], bad[1])
		}
	}
}

func TestUUID4(t *testing.T) {
	id, err := uuid4()
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(id, "-")
	if len(id) != 36 || len(parts) != 5 || parts[2][0] != '4' || !strings.ContainsRune("89ab", rune(parts[3][0])) {
		t.Errorf("uuid4() = %q, want a version 4 UUID", id)
	}
}

func TestRunRejectsBadArguments(t *testing.T) {
	if err := run([]string{"a", "b", "c"}); err == nil || err.Error() != usage {
		t.Errorf("run with 3 arguments = %v, want the usage message", err)
	}
	if err := run([]string{"bin", "../1", "amd64", t.TempDir()}); err == nil || !strings.Contains(err.Error(), "VERSION") {
		t.Errorf("run with a bad VERSION = %v, want a VERSION error", err)
	}
}
