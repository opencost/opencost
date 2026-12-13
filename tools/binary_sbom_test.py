"""Tests for tools/binary-sbom.

Run from the repository root:

    python3 -I -B -m unittest discover -s tools -p binary_sbom_test.py
"""

import base64
import importlib.machinery
import importlib.util
import os
import unittest

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "binary-sbom")
_loader = importlib.machinery.SourceFileLoader("binary_sbom", SCRIPT)
binary_sbom = importlib.util.module_from_spec(
    importlib.util.spec_from_loader("binary_sbom", _loader)
)
_loader.exec_module(binary_sbom)

MAIN = "github.com/opencost/opencost"
CORE = "github.com/opencost/opencost/core"
MAIN_VERSION = "v0.0.0-20261213015152-04b8a7531888"
BINARY_SHA256 = "ab" * 32
H1_BYTES = bytes(range(32))
H1 = "h1:" + base64.b64encode(H1_BYTES).decode()


def purl_ref(locator):
    return {
        "referenceCategory": "PACKAGE-MANAGER",
        "referenceType": "purl",
        "referenceLocator": locator,
    }


def spdx_doc(binary_count=1):
    binary = {
        "name": "opencost",
        "primaryPackagePurpose": "FILE",
        "checksums": [
            {"algorithm": "SHA1", "checksumValue": "00"},
            {"algorithm": "SHA256", "checksumValue": "from-syft"},
        ],
    }
    packages = [dict(binary) for _ in range(binary_count)]
    packages += [
        {
            "name": MAIN,
            "versionInfo": MAIN_VERSION,
            "externalRefs": [purl_ref(f"pkg:golang/{MAIN}@{MAIN_VERSION}")],
        },
        {
            "name": CORE,
            "versionInfo": "UNKNOWN",
            "externalRefs": [purl_ref(f"pkg:golang/{CORE}")],
        },
        {
            "name": "github.com/aws/aws-sdk-go-v2",
            "versionInfo": "v1.41.0",
            "externalRefs": [purl_ref("pkg:golang/github.com/aws/aws-sdk-go-v2@v1.41.0")],
        },
        {
            "name": "k8s.io/api",
            "versionInfo": "v0.35.0",
            "externalRefs": [purl_ref("pkg:golang/k8s.io/api@v0.35.0")],
        },
        {"name": "no-purl", "versionInfo": "1"},
    ]
    return {
        "creationInfo": {"creators": ["Organization: Anchore, Inc", "Tool: syft-1.57.2"]},
        "documentNamespace": "https://anchore.com/syft/file/opencost",
        "packages": packages,
    }


def cyclonedx_bom():
    return {
        "metadata": {"component": {"type": "file", "name": "opencost", "version": "x"}},
        "components": [
            {"name": MAIN, "version": MAIN_VERSION, "purl": f"pkg:golang/{MAIN}@{MAIN_VERSION}"},
            {"name": CORE, "version": "UNKNOWN", "purl": f"pkg:golang/{CORE}?type=module"},
            {
                "name": "github.com/aws/aws-sdk-go-v2",
                "version": "v1.41.0",
                "purl": "pkg:golang/github.com/aws/aws-sdk-go-v2@v1.41.0",
                "properties": [{"name": "syft:metadata:h1Digest", "value": H1}],
            },
            {
                "name": "k8s.io/api",
                "version": "v0.35.0",
                "purl": "pkg:golang/k8s.io/api@v0.35.0",
                "hashes": [{"alg": "SHA-256", "content": "kept"}],
                "properties": [{"name": "syft:metadata:h1Digest", "value": H1}],
            },
            {"name": "no-purl", "version": "1"},
        ],
    }


class WithVersionTest(unittest.TestCase):
    def test_adds_version(self):
        cases = [
            ("pkg:golang/example.com/m", "pkg:golang/example.com/m@v1.0.0"),
            ("pkg:golang/example.com/m?type=module", "pkg:golang/example.com/m@v1.0.0?type=module"),
            ("pkg:golang/example.com/m#sub/dir", "pkg:golang/example.com/m@v1.0.0#sub/dir"),
            (
                "pkg:golang/example.com/m?type=module#sub/dir",
                "pkg:golang/example.com/m@v1.0.0?type=module#sub/dir",
            ),
        ]
        for purl, want in cases:
            with self.subTest(purl=purl):
                self.assertEqual(binary_sbom.with_version(purl, "v1.0.0"), want)

    def test_keeps_existing_version(self):
        for purl in (
            "pkg:golang/example.com/m@v0.1.0",
            "pkg:golang/example.com/m@v0.1.0?type=module",
            "pkg:golang/example.com/m@v0.1.0#sub",
            "pkg:golang/example.com/m@v0.1.0?type=module#sub",
        ):
            with self.subTest(purl=purl):
                self.assertEqual(binary_sbom.with_version(purl, "v1.0.0"), purl)


class MainModuleVersionTest(unittest.TestCase):
    def test_returns_main_module_version(self):
        components = [{"name": "other", "version": "v9"}, {"name": MAIN, "version": "v1"}]
        self.assertEqual(binary_sbom.main_module_version(components, "version"), "v1")
        packages = [{"name": MAIN, "versionInfo": "v2"}]
        self.assertEqual(binary_sbom.main_module_version(packages, "versionInfo"), "v2")

    def test_ignores_missing_and_unknown(self):
        for version in (None, "", "UNKNOWN"):
            with self.subTest(version=version):
                components = [{"name": MAIN, "version": version}, {"name": "other", "version": "v9"}]
                self.assertIsNone(binary_sbom.main_module_version(components, "version"))
        self.assertIsNone(binary_sbom.main_module_version([{"name": MAIN, "version": "v1"}], "versionInfo"))


class AnnotateSPDXTest(unittest.TestCase):
    def test_annotates(self):
        doc = binary_sbom.annotate_spdx(spdx_doc(), "1.2.3", "arm64", BINARY_SHA256)
        self.assertEqual(doc["creationInfo"]["creators"], ["Organization: OpenCost", "Tool: syft-1.57.2"])
        self.assertTrue(
            doc["documentNamespace"].startswith("https://opencost.io/spdxdocs/opencost-1.2.3-linux-arm64-")
        )
        pkgs = {p["name"]: p for p in doc["packages"]}

        binary = pkgs["opencost"]
        self.assertEqual(binary["supplier"], "Organization: OpenCost")
        self.assertEqual(binary["originator"], "Organization: OpenCost")
        self.assertEqual(binary["licenseDeclared"], "Apache-2.0")
        self.assertEqual(
            binary["checksums"],
            [
                {"algorithm": "SHA1", "checksumValue": "00"},
                {"algorithm": "SHA256", "checksumValue": BINARY_SHA256},
            ],
        )

        core = pkgs[CORE]
        self.assertEqual(core["supplier"], "Organization: OpenCost")
        self.assertEqual(core["originator"], "Organization: OpenCost")
        self.assertEqual(core["licenseDeclared"], "Apache-2.0")
        self.assertEqual(core["versionInfo"], MAIN_VERSION)
        self.assertEqual(core["externalRefs"][0]["referenceLocator"], f"pkg:golang/{CORE}@{MAIN_VERSION}")

        aws = pkgs["github.com/aws/aws-sdk-go-v2"]
        self.assertEqual(aws["supplier"], "Organization: github.com/aws")
        self.assertNotIn("originator", aws)
        self.assertNotIn("licenseDeclared", aws)
        self.assertEqual(aws["versionInfo"], "v1.41.0")
        self.assertEqual(pkgs["k8s.io/api"]["supplier"], "Organization: k8s.io")
        self.assertNotIn("supplier", pkgs["no-purl"])

    def test_requires_exactly_one_binary_package(self):
        for count in (0, 2):
            with self.subTest(count=count):
                with self.assertRaisesRegex(ValueError, f"exactly one SPDX package.*found {count}"):
                    binary_sbom.annotate_spdx(spdx_doc(count), "1.2.3", "amd64", BINARY_SHA256)


class AnnotateCycloneDXTest(unittest.TestCase):
    def test_annotates(self):
        bom = binary_sbom.annotate_cyclonedx(cyclonedx_bom(), "1.2.3", BINARY_SHA256)
        org = {"name": "OpenCost", "url": ["https://opencost.io"]}
        meta = bom["metadata"]
        self.assertEqual(meta["authors"], [{"name": "OpenCost"}])
        self.assertEqual(meta["manufacturer"], org)
        self.assertEqual(meta["supplier"], org)
        self.assertEqual(
            meta["component"],
            {
                "type": "application",
                "name": "opencost",
                "version": "1.2.3",
                "supplier": org,
                "manufacturer": org,
                "licenses": [{"license": {"id": "Apache-2.0"}}],
                "hashes": [{"alg": "SHA-256", "content": BINARY_SHA256}],
            },
        )
        comps = {c["name"]: c for c in bom["components"]}

        core = comps[CORE]
        self.assertEqual(core["supplier"], org)
        self.assertEqual(core["licenses"], [{"license": {"id": "Apache-2.0"}}])
        self.assertEqual(core["version"], MAIN_VERSION)
        self.assertEqual(core["purl"], f"pkg:golang/{CORE}@{MAIN_VERSION}?type=module")

        aws = comps["github.com/aws/aws-sdk-go-v2"]
        self.assertEqual(aws["supplier"], {"name": "github.com/aws", "url": ["https://github.com/aws"]})
        self.assertNotIn("licenses", aws)
        self.assertEqual(aws["hashes"], [{"alg": "SHA-256", "content": H1_BYTES.hex()}])

        k8s = comps["k8s.io/api"]
        self.assertEqual(k8s["supplier"], {"name": "k8s.io", "url": ["https://k8s.io"]})
        self.assertEqual(k8s["hashes"], [{"alg": "SHA-256", "content": "kept"}])
        self.assertNotIn("supplier", comps["no-purl"])


if __name__ == "__main__":
    unittest.main()
