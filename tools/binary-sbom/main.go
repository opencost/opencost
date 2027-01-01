// Command binary-sbom generates SPDX and CycloneDX SBOMs for an OpenCost
// release binary.
//
// Usage, from the repository root:
//
//	go run ./tools/binary-sbom BINARY VERSION ARCH OUTDIR
//
// It writes OUTDIR/opencost-VERSION-linux-ARCH.spdx.json and
// OUTDIR/opencost-VERSION-linux-ARCH.cdx.json, and needs syft on PATH.
//
// Syft reads the Go modules from the binary's build info, and their licences
// from the local Go module cache (GOMODCACHE), which the build has filled. Set
// SYFT_GOLANG_SEARCH_REMOTE_LICENSES=true to also look them up through the Go
// module proxy. binary-sbom then fills in what Syft leaves empty or generic:
//
//   - the OpenCost project as the SBOM author, as manufacturer and supplier of
//     the binary, and as supplier of the OpenCost Go modules
//     (github.com/opencost/...);
//   - the binary's SHA-256 hash and licence (Apache-2.0);
//   - the licence and version of the OpenCost Go modules, which are built from
//     this repository (the main module and its local replace directives);
//   - a supplier for every other Go module, taken from its module path: host
//     and owner for github.com, gitlab.com and bitbucket.org (for example
//     github.com/aws), otherwise the domain (for example k8s.io);
//   - a SHA-256 hash for each Go module in the CycloneDX document, taken from
//     the module's go.sum (h1) hash in the build info, as Syft already does for
//     SPDX.
package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	usage = "usage: go run ./tools/binary-sbom BINARY VERSION ARCH OUTDIR"

	project             = "OpenCost"
	projectURL          = "https://opencost.io"
	projectLicense      = "Apache-2.0"
	mainModule          = "github.com/opencost/opencost"
	projectModulePrefix = "github.com/opencost/"
	goPurlPrefix        = "pkg:golang/"
	h1DigestProperty    = "syft:metadata:h1Digest"
)

// ownerHosts are the module hosts whose supplier is the host and the first
// path element (the owner), for example github.com/aws.
var ownerHosts = map[string]bool{
	"github.com":    true,
	"gitlab.com":    true,
	"bitbucket.org": true,
}

// fileNamePart is what VERSION and ARCH may contain. Both become part of the
// output file names, so neither may hold a path separator or be "..".
var fileNamePart = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]*$`)

// object is a JSON object as decoded by encoding/json. Syft's documents are
// edited as generic JSON, so that every field this command does not set is
// written back unchanged.
type object = map[string]any

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "binary-sbom: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) != 4 {
		return errors.New(usage)
	}
	binary, version, arch, outDir := args[0], args[1], args[2], args[3]
	if err := checkFileNameParts(version, arch); err != nil {
		return err
	}
	syft, err := exec.LookPath("syft")
	if err != nil {
		return errors.New("syft is not on PATH")
	}

	sum, err := fileSHA256(binary)
	if err != nil {
		return err
	}
	env, err := syftEnv()
	if err != nil {
		return err
	}

	tmp, err := os.MkdirTemp("", "binary-sbom-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	spdxRaw := filepath.Join(tmp, "sbom.spdx.json")
	cdxRaw := filepath.Join(tmp, "sbom.cdx.json")

	cmd := exec.Command(syft,
		"scan", "file:"+binary,
		"--source-name", "opencost",
		"--source-version", version,
		"-o", "spdx-json="+spdxRaw,
		"-o", "cyclonedx-json="+cdxRaw,
		"-q",
	)
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("syft scan %s: %w", binary, err)
	}

	spdx, err := readJSON(spdxRaw)
	if err != nil {
		return err
	}
	id, err := uuid4()
	if err != nil {
		return err
	}
	if err := annotateSPDX(spdx, version, arch, sum, id); err != nil {
		return fmt.Errorf("%s: %w", binary, err)
	}
	cdx, err := readJSON(cdxRaw)
	if err != nil {
		return err
	}
	annotateCycloneDX(cdx, version, sum)

	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	base := filepath.Join(outDir, fmt.Sprintf("opencost-%s-linux-%s", version, arch))
	for _, out := range []struct {
		path string
		doc  object
	}{
		{base + ".spdx.json", spdx},
		{base + ".cdx.json", cdx},
	} {
		if err := writeJSON(out.path, out.doc); err != nil {
			return err
		}
		fmt.Println(out.path)
	}
	return nil
}

func checkFileNameParts(version, arch string) error {
	for _, p := range []struct{ name, value string }{{"VERSION", version}, {"ARCH", arch}} {
		if !fileNamePart.MatchString(p.value) || strings.Contains(p.value, "..") {
			return fmt.Errorf("%s %q may hold only letters, digits and . _ + -, and must start with a letter or digit", p.name, p.value)
		}
	}
	return nil
}

// syftEnv is the environment for syft: licences come from the local module
// cache, and syft does not check for updates.
func syftEnv() ([]string, error) {
	env := os.Environ()
	setDefault := func(key, value string) {
		if _, ok := os.LookupEnv(key); !ok {
			env = append(env, key+"="+value)
		}
	}
	setDefault("SYFT_CHECK_FOR_APP_UPDATE", "false")
	// exec.Cmd uses the last value of a duplicated key, so this overrides.
	env = append(env, "SYFT_GOLANG_SEARCH_LOCAL_MOD_CACHE_LICENSES=true")
	// The build has already put every module in the cache. Set this to true
	// to look up licences that are missing there through the Go module proxy.
	setDefault("SYFT_GOLANG_SEARCH_REMOTE_LICENSES", "false")
	if _, ok := os.LookupEnv("SYFT_GOLANG_LOCAL_MOD_CACHE_DIR"); !ok {
		if goBin, err := exec.LookPath("go"); err == nil {
			out, err := exec.Command(goBin, "env", "GOMODCACHE").Output()
			if err != nil {
				return nil, fmt.Errorf("go env GOMODCACHE: %w", err)
			}
			if dir := strings.TrimSpace(string(out)); dir != "" {
				env = append(env, "SYFT_GOLANG_LOCAL_MOD_CACHE_DIR="+dir)
			}
		}
	}
	return env, nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("hash %s: %w", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// uuid4 returns a random (version 4) UUID.
func uuid4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// readJSON decodes a JSON object, keeping numbers as written.
func readJSON(path string) (object, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var doc object
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	return doc, nil
}

func writeJSON(path string, doc object) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return fmt.Errorf("encode %s: %w", path, err)
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

// isRepoModule reports whether a Go module is built from this repository.
func isRepoModule(path string) bool {
	return path == mainModule || strings.HasPrefix(path, mainModule+"/")
}

// supplierOf returns the namespace that publishes a Go module, from its
// module path.
func supplierOf(path string) string {
	if strings.HasPrefix(path, projectModulePrefix) {
		return project
	}
	if path == "stdlib" {
		return "golang.org"
	}
	parts := strings.Split(path, "/")
	if ownerHosts[parts[0]] && len(parts) > 1 {
		return parts[0] + "/" + parts[1]
	}
	return parts[0]
}

func supplierURL(name string) string {
	if name == project {
		return projectURL
	}
	return "https://" + name
}

// goModulePath returns the module path of a pkg:golang purl, without
// version, qualifiers or subpath, and false for any other purl.
func goModulePath(purl string) (string, bool) {
	path, ok := strings.CutPrefix(purl, goPurlPrefix)
	if !ok {
		return "", false
	}
	if i := strings.IndexAny(path, "?#@"); i >= 0 {
		path = path[:i]
	}
	return path, path != ""
}

// cutLast slices s around the last instance of sep.
func cutLast(s, sep string) (before, after string, found bool) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+len(sep):], true
}

// withVersion adds a version to a pkg:golang purl that has none.
//
// The purl specification orders the components as
// scheme:type/namespace/name@version?qualifiers#subpath, and parses them
// from the right: '#' first, then '?', then '@'. The version therefore goes
// before any qualifiers and subpath.
func withVersion(purl, version string) string {
	rest, subpath, hasSubpath := cutLast(purl, "#")
	rest, qualifiers, hasQualifiers := cutLast(rest, "?")
	if strings.Contains(strings.TrimPrefix(rest, goPurlPrefix), "@") {
		return purl
	}
	out := rest + "@" + version
	if hasQualifiers {
		out += "?" + qualifiers
	}
	if hasSubpath {
		out += "#" + subpath
	}
	return out
}

// h1ToSHA256 converts a go.sum h1 hash to a hex SHA-256 digest.
func h1ToSHA256(h1 string) (string, bool) {
	b64, ok := strings.CutPrefix(h1, "h1:")
	if !ok {
		return "", false
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil || len(raw) != sha256.Size {
		return "", false
	}
	return hex.EncodeToString(raw), true
}

func knownVersion(v string) bool {
	return v != "" && v != "UNKNOWN"
}

// mainModuleVersion returns the version of the main module, read from key.
func mainModuleVersion(items []object, key string) (string, bool) {
	for _, item := range items {
		if str(item, "name") == mainModule && knownVersion(str(item, key)) {
			return str(item, key), true
		}
	}
	return "", false
}

func str(o object, key string) string {
	s, _ := o[key].(string)
	return s
}

// objects returns the JSON objects in a JSON array. Each is the same map as
// in the array, so changes to it change the document.
func objects(v any) []object {
	list, _ := v.([]any)
	out := make([]object, 0, len(list))
	for _, item := range list {
		if o, ok := item.(object); ok {
			out = append(out, o)
		}
	}
	return out
}

func hasItems(v any) bool {
	list, _ := v.([]any)
	return len(list) > 0
}

// child returns o[key] as an object, setting it to an empty one if it is
// missing or not an object.
func child(o object, key string) object {
	if c, ok := o[key].(object); ok {
		return c
	}
	c := object{}
	o[key] = c
	return c
}

func projectLicenses() []any {
	return []any{object{"license": object{"id": projectLicense}}}
}

func organization(name string) object {
	return object{"name": name, "url": []any{supplierURL(name)}}
}

func annotateCycloneDX(bom object, version, sum string) {
	meta := child(bom, "metadata")
	meta["authors"] = []any{object{"name": project}}
	meta["manufacturer"] = organization(project)
	meta["supplier"] = organization(project)

	binary := child(meta, "component")
	binary["type"] = "application"
	binary["name"] = "opencost"
	binary["version"] = version
	binary["supplier"] = organization(project)
	binary["manufacturer"] = organization(project)
	binary["licenses"] = projectLicenses()
	binary["hashes"] = []any{object{"alg": "SHA-256", "content": sum}}

	components := objects(bom["components"])
	mainVersion, hasMainVersion := mainModuleVersion(components, "version")
	for _, c := range components {
		path, ok := goModulePath(str(c, "purl"))
		if !ok {
			continue
		}
		c["supplier"] = organization(supplierOf(path))
		if isRepoModule(path) {
			c["licenses"] = projectLicenses()
			if !knownVersion(str(c, "version")) && hasMainVersion {
				c["version"] = mainVersion
				c["purl"] = withVersion(str(c, "purl"), mainVersion)
			}
		}
		var h1 string
		for _, p := range objects(c["properties"]) {
			if str(p, "name") == h1DigestProperty {
				h1 = str(p, "value")
			}
		}
		if digest, ok := h1ToSHA256(h1); ok && !hasItems(c["hashes"]) {
			c["hashes"] = []any{object{"alg": "SHA-256", "content": digest}}
		}
	}
}

// spdxPurl returns a package's purl external reference.
func spdxPurl(pkg object) (object, bool) {
	for _, ref := range objects(pkg["externalRefs"]) {
		if str(ref, "referenceType") == "purl" {
			return ref, true
		}
	}
	return nil, false
}

func annotateSPDX(doc object, version, arch, sum, namespaceID string) error {
	packages := objects(doc["packages"])
	binaryIndex, binaries := -1, 0
	for i, p := range packages {
		if str(p, "primaryPackagePurpose") == "FILE" && str(p, "name") == "opencost" {
			binaryIndex = i
			binaries++
		}
	}
	if binaries != 1 {
		return fmt.Errorf(`expected exactly one SPDX package for the binary (primaryPackagePurpose "FILE", name "opencost"), found %d`, binaries)
	}

	info := child(doc, "creationInfo")
	creators := []any{"Organization: " + project}
	if list, ok := info["creators"].([]any); ok {
		for _, c := range list {
			if s, ok := c.(string); ok && strings.HasPrefix(s, "Tool:") {
				creators = append(creators, s)
			}
		}
	}
	info["creators"] = creators
	doc["documentNamespace"] = fmt.Sprintf("%s/spdxdocs/opencost-%s-linux-%s-%s", projectURL, version, arch, namespaceID)

	mainVersion, hasMainVersion := mainModuleVersion(packages, "versionInfo")
	for i, pkg := range packages {
		if i == binaryIndex {
			pkg["supplier"] = "Organization: " + project
			pkg["originator"] = "Organization: " + project
			pkg["licenseDeclared"] = projectLicense
			sums := []any{}
			for _, c := range objects(pkg["checksums"]) {
				if str(c, "algorithm") != "SHA256" {
					sums = append(sums, c)
				}
			}
			pkg["checksums"] = append(sums, object{"algorithm": "SHA256", "checksumValue": sum})
			continue
		}
		ref, ok := spdxPurl(pkg)
		if !ok {
			continue
		}
		path, ok := goModulePath(str(ref, "referenceLocator"))
		if !ok {
			continue
		}
		pkg["supplier"] = "Organization: " + supplierOf(path)
		if isRepoModule(path) {
			pkg["originator"] = "Organization: " + project
			pkg["licenseDeclared"] = projectLicense
			if !knownVersion(str(pkg, "versionInfo")) && hasMainVersion {
				pkg["versionInfo"] = mainVersion
				ref["referenceLocator"] = withVersion(str(ref, "referenceLocator"), mainVersion)
			}
		}
	}
	return nil
}
