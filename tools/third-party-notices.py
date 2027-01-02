#!/usr/bin/env python3
"""Writes THIRD_PARTY_NOTICES: the licenses of the software that the runv8 binaries contain.

    python3 tools/third-party-notices.py                       write THIRD_PARTY_NOTICES at the repository root
    python3 tools/third-party-notices.py --check               exit 1 if the file is not what this would write
    python3 tools/third-party-notices.py --check-local         check the component list and locally available texts without the network
    python3 tools/third-party-notices.py --check-archive FILE  compare the V8 table with the symbols of librusty_v8.a

What is generated, and what is typed here:
  - Go modules: the modules `go list -deps` finds under ./cmd for linux/amd64, with the
    license files in their module directories and below; the Go standard library from GOROOT.
  - Rust crates: the normal (not build-only, not proc-macro) dependencies of host/ from
    `cargo metadata`, including dependencies reached through runv8's own Host libraries,
    with the license files in their crate directories and below; the Rust standard library
    and its own third-party crates from the toolchain's COPYRIGHT-library.html.
  - Code that runv8's own sources take from another project is no module or crate: TAKEN below is
    a table written by hand, of the files that hold it and of what was changed, with the license
    texts read from the vendored sources or fetched from the pinned upstream commit.
  - The Unicode data for the Workers URL API is generated from the versioned Unicode data files
    listed in tools/unicode-idna/manifest.json. The license text is in the same directory.
  - The prebuilt V8 archive (rusty_v8) is not a list the tools can read: UPSTREAM below is
    a table written by hand. It names what the archive links in, with the license files taken
    from the upstream repositories at the commits that rusty_v8 pins for its version (the
    crates.io package of the v8 crate carries none). --check-archive tests the table against
    the archive: every component with a symbol signature must have symbols in it, and the
    components in ABSENT (those a V8 build can include, and this one does not) must have none.
    A header-only component has no signature; it is in the table because V8's build files
    compile its header. A run stops when the v8 version in host/Cargo.lock or the Rust version
    in rust-toolchain.toml moves away from the table, so a version bump cannot leave the
    table stale: update it, run --check-archive against the new archive, then run this again.

Needs go, cargo, python3 and (except for --check-local and --check-archive) network access;
fetched files are cached in --cache (default ~/.cache/runv8-notices). The module and registry
caches must hold the locked versions.
"""

import argparse
import base64
import hashlib
import html.parser
import json
import os
import re
import subprocess
import sys
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

V8_CRATE_VERSION = "158.1.0"
RUST_VERSION = "1.100.1"
HOST_LIBRARY_MANIFESTS = {
    "runv8-execution": "host/crates/execution/Cargo.toml",
    "runv8-runtime": "host/crates/runtime/Cargo.toml",
}

GITHUB = "https://raw.githubusercontent.com/%s/%s/%s"
GOOGLESOURCE = "https://chromium.googlesource.com/%s/+/%s/%s?format=TEXT"


def gh(repo, sha, path):
    return GITHUB % (repo, sha, path)


def gs(repo, sha, path):
    return GOOGLESOURCE % (repo, sha, path)


# The commits that rusty_v8 pins at its tag v158.1.0 (its submodules; denoland/v8 is one of them).
# A component's version in the list is the first 12 characters of its commit.
V8_SHA = "297f7771e10071f09a77a53b3d1955957e4ceca5"
FP16_SHA = "782eea126dc5c755827be751a099eb01826175cf"
LLVM_LIBC_SHA = "631cc29c6dde5bafcf4b22674af6ecad67147977"  # the commit V8's DEPS pins for third_party/llvm-libc/src
ICU_SHA = "2a51536dfb3b448bdf3dae70c782ea2879c90904"
ABSEIL_SHA = "9a0a43cbad88a77703bd73093011a62bbe0a6740"
LIBCXX_SHA = "9ba7713d3a0f1e179904c984bb626748b15e57d6"
LIBCXXABI_SHA = "440f88852530ac197479edb1463dda1916692cce"
SIMDUTF_SHA = "f7356eed293f8208c40b3c1b344a50bd70971983"
HIGHWAY_SHA = "2607d3b5b0113992fe84d3848859eae13b3b52c1"
FAST_FLOAT_SHA = "42f254836ee416ffcf2f4e6576260003ac33d48c"
DRAGONBOX_SHA = "beeeef91cf6fef89a4d4ba5e95d47ca64ccb3a44"
LLVM = "external/github.com/llvm/llvm-project"

# (name, version, SPDX expression, [license file URLs], regular expression that matches a
# demangled symbol of the component in the archive, or None for a header-only component).
UPSTREAM = [
    ("rusty_v8 (the v8 crate)", V8_CRATE_VERSION, "MIT",
     [gh("denoland/rusty_v8", "v" + V8_CRATE_VERSION, "LICENSE")], r"\bv8__"),
    ("V8", "15.8.62.23", "BSD-3-Clause",
     [gh("denoland/v8", V8_SHA, p) for p in ("LICENSE", "LICENSE.fdlibm", "LICENSE.strongtalk")],
     r"v8::base::ieee754::sin"),
    ("V8: array-sort (third_party/v8/builtins)", "bundled with V8", "Python-2.0 (see text)",
     [gh("denoland/v8", V8_SHA, "third_party/v8/builtins/LICENSE")], r"array-sort-tq\.o:"),
    ("V8: fp16-inl.h (third_party/v8/codegen)", "bundled with V8", "MIT",
     [gh("denoland/v8", V8_SHA, "third_party/v8/codegen/LICENSE")], None),
    ("V8: siphash", "bundled with V8", "CC0-1.0",
     [gh("denoland/v8", V8_SHA, "third_party/siphash/LICENSE")], r"halfsiphash"),
    ("V8: utf8-decoder", "bundled with V8", "MIT",
     [gh("denoland/v8", V8_SHA, "third_party/utf8-decoder/LICENSE")], r"Utf8DfaDecoder"),
    ("V8: rapidhash", "bundled with V8", "BSD-2-Clause",
     [gh("denoland/v8", V8_SHA, "third_party/rapidhash-v8/LICENSE")], None),
    ("V8: inspector_protocol", "bundled with V8", "BSD-3-Clause",
     [gh("denoland/v8", V8_SHA, "third_party/inspector_protocol/LICENSE")], r"crdtp::"),
    ("V8: valgrind.h", "bundled with V8", "BSD-style (see text)",
     [gh("denoland/v8", V8_SHA, "third_party/valgrind/LICENSE")], None),
    ("V8: FP16", FP16_SHA[:12], "MIT",
     [gh("denoland/v8", V8_SHA, "third_party/fp16/LICENSE")], None),
    ("LLVM libc", LLVM_LIBC_SHA[:12], "Apache-2.0 WITH LLVM-exception",
     [gs(LLVM + "/libc", LLVM_LIBC_SHA, "LICENSE.TXT")], r"__llvm_libc"),
    ("ICU", ICU_SHA[:12], "Unicode-3.0 (see text)",
     [gs("chromium/deps/icu", ICU_SHA, "LICENSE")], r"icu_[0-9]+::"),
    ("Abseil", ABSEIL_SHA[:12], "Apache-2.0",
     [gs("chromium/src/third_party/abseil-cpp", ABSEIL_SHA, "LICENSE")], r"absl::"),
    ("libc++", LIBCXX_SHA[:12], "Apache-2.0 WITH LLVM-exception",
     [gs(LLVM + "/libcxx", LIBCXX_SHA, p) for p in ("LICENSE.TXT", "CREDITS.TXT")], r"std::__Cr::"),
    ("libc++abi", LIBCXXABI_SHA[:12], "Apache-2.0 WITH LLVM-exception",
     [gs(LLVM + "/libcxxabi", LIBCXXABI_SHA, p) for p in ("LICENSE.TXT", "CREDITS.TXT")], r"__cxxabiv1::"),
    ("simdutf", SIMDUTF_SHA[:12], "Apache-2.0 OR MIT",
     [gs("chromium/src/third_party/simdutf", SIMDUTF_SHA, "LICENSE")], r"simdutf::"),
    ("Highway", HIGHWAY_SHA[:12], "Apache-2.0 OR BSD-3-Clause",
     [gs("external/github.com/google/highway", HIGHWAY_SHA, "LICENSE")], r"hwy::"),
    ("fast_float", FAST_FLOAT_SHA[:12], "Apache-2.0 OR MIT OR BSL-1.0",
     [gs("external/github.com/fastfloat/fast_float", FAST_FLOAT_SHA, p)
      for p in ("LICENSE-APACHE", "LICENSE-MIT", "LICENSE-BOOST")], r"fast_float::"),
    ("Dragonbox", DRAGONBOX_SHA[:12], "Apache-2.0 WITH LLVM-exception OR BSL-1.0",
     [gs("external/github.com/jk-jeon/dragonbox", DRAGONBOX_SHA, p)
      for p in ("LICENSE-Apache2-LLVM", "LICENSE-Boost")], r"jkj::dragonbox::"),
]

WORKERD_SHA = "d414dccaea47e4ce00b4e9019739efab0c1120f6"
SPHLIB_SHA = "15b6b8d8f3e4a43c58ba102d712fa6b8a3317035"
SPHLIB_DIR = "host/vendor/sphlib/"

# (name, commit, SPDX expression, repository, [notes], [license URLs or local paths],
# [(file here, file there, what it holds and what was changed)]). The name has no space: it is read
# back from the "Used by" lines.
TAKEN = [
    ("workerd", WORKERD_SHA, "Apache-2.0", "https://github.com/cloudflare/workerd",
     ["Copyright (c) 2017-2026 Cloudflare, Inc."],
     [gh("cloudflare/workerd", WORKERD_SHA, "LICENSE")],
     [("host/src/adapters/network/workerd.rs", "src/rust/cxx/kj-hyper/client.rs",
       ["The transport of a connection of a pooled HTTP/1.1 client, the resending of a request and",
        "a response's reason phrase. Changed: the Host's own pool of idle connections; the kj types",
        "and the WebSocket, CONNECT, proxy and tunnel paths are left out; bodies are whole; other",
        "limits of a response head; the transport counts the memory the connection holds."]),
      ("host/src/adapters/network/workerd_tls.rs", "src/rust/cxx/kj-hyper/tls.rs",
       ["The TLS client configuration and handshake. Changed: one configuration for the process,",
        "with the node's certificate authorities or those of webpki-roots; no platform verifier,",
        "client certificates, extra trust or server side; no session resumption; ring alone",
        "verifies signatures; HTTP/1.1 only."])]),
    ("sphlib", SPHLIB_SHA, "MIT", "https://github.com/pornin/sphlib",
     ["Copyright (c) 2007-2011  Projet RNRT SAPHIR",
      "Changes and upstream checksums are recorded in host/vendor/sphlib/README.md."],
     # Every vendored C file and header carries the same embedded notice.
     [SPHLIB_DIR + "LICENSE", SPHLIB_DIR + "c/sph_types.h"],
     [(SPHLIB_DIR + path, path, details) for path, details in [
         ("c/sha1.c", ["SHA-1."]),
         ("c/sha2.c", ["SHA-256 and SHA-224."]),
         ("c/sha2big.c", ["SHA-384 and SHA-512."]),
         ("c/md_helper.c", ["Shared digest update and finalization code."]),
         ("c/sph_sha1.h", ["SHA-1 declarations."]),
         ("c/sph_sha2.h", ["SHA-2 declarations."]),
         ("c/sph_types.h", ["Shared types and utilities."]),
     ]]),
]

# What a V8 build can link in (some of it from the same repositories) and this archive does not:
# no symbol of these may be in it. The LGPL code of glibc is not in the V8 commit above at all
# (it has no third_party/glibc). The sin, cos, tan and other math functions in ieee754.o, and the
# string-to-float conversion of libc++'s charconv in charconv.o, are LLVM libc code, which is in
# the table above.
ABSENT = [
    ("zlib (Chromium's, symbols prefixed Cr_z_)", r"Cr_z_|\s(inflate|deflate|inflateInit_|zlibVersion)$|compression_utils|GzipUncompress"),
    ("glibc math (LGPL)", r"__branred|__mpsin|__mpcos|dosincos|\s(__sin|__cos)$"),
    ("libunwind", r"\b(unw_init_local|unw_step|unw_get_reg|_Unwind_Backtrace)\b"),
    ("partition_alloc", r"partition_alloc::"),
    ("jsoncpp", r"Json::(Value|Reader)"),
    ("re2", r"re2::"),
    ("Wasm C API (third_party/wasm-api)", r"wasm_engine_new|wasm_store_new"),
    ("fadec / disarm", r"fadec|disarm"),
    ("ICU4X (third_party/rust/icu_capi)", r"icu_capi"),
]

LICENSE_FILE = re.compile(r"^(LICEN[CS]E|COPYING|NOTICE|PATENTS|UNLICENSE)([-._].*)?$", re.I)
RULE = "=" * 78
THIN = "-" * 78


def die(message):
    print("third-party-notices: " + message, file=sys.stderr)
    sys.exit(1)


def run(argv, cwd=ROOT, **kwargs):
    done = subprocess.run(argv, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, **kwargs)
    if done.returncode != 0:
        die("%s failed:\n%s" % (" ".join(argv), done.stderr.strip()))
    return done.stdout


def read_license_files(directory):
    """The license-like files at the top of a directory, as {file name: text}."""
    found = {}
    for name in sorted(os.listdir(directory)):
        path = os.path.join(directory, name)
        if LICENSE_FILE.match(name) and os.path.isfile(path):
            with open(path, "rb") as f:
                found[name] = f.read().decode("utf-8", "replace")
    return found


def unreadable(error):
    die("cannot look for license files in %s: %s" % (error.filename, error.strerror))


def read_package_license_files(directory):
    """Those of a package, as {path in the package: text}: code that it took from elsewhere can have
    a license file beside it. None when the package has no license file of its own, at its top."""
    found = read_license_files(directory)
    if not found:
        return None
    for below, _, _ in os.walk(directory, onerror=unreadable):
        if below != directory:
            for name, text in read_license_files(below).items():
                found[os.path.relpath(os.path.join(below, name), directory)] = text
    return found


def go_components():
    env = dict(os.environ, GOOS="linux", GOARCH="amd64")
    listing = run(["go", "list", "-deps", "-f",
                   "{{with .Module}}{{if not .Main}}{{.Path}}\t{{.Version}}\t{{.Dir}}{{end}}{{end}}", "./cmd/..."],
                  env=env)
    modules = sorted({tuple(line.split("\t")) for line in listing.splitlines() if line})
    components = []
    for path, version, directory in modules:
        files = read_package_license_files(directory)
        if not files:
            die("Go module %s %s has no license file in %s" % (path, version, directory))
        components.append(("Go module " + path, version, "", files))
    goroot = run(["go", "env", "GOROOT"], env=env).strip()
    files = read_license_files(goroot)
    if "LICENSE" not in files:
        die("no LICENSE in GOROOT " + goroot)
    version = run(["go", "env", "GOVERSION"], env=env).strip()
    with open(os.path.join(ROOT, "go.mod")) as f:
        wanted = re.search(r"^go (\S+)$", f.read(), re.M).group(1)
    if version != "go" + wanted:
        die("this is %s but go.mod says go %s: the Go standard library in the binaries is the one go.mod names, "
            "so its license text and this list must come from that version (run with GOTOOLCHAIN=go%s)"
            % (version, wanted, wanted))
    components.append(("Go standard library", version, "BSD-3-Clause", files))
    return components


class _PlainText(html.parser.HTMLParser):
    """The text of an HTML page: block elements end lines, <pre> keeps its line breaks."""

    BLOCKS = {"p", "div", "br", "li", "ul", "ol", "pre", "tr", "table", "hr", "details", "summary",
              "h1", "h2", "h3", "h4", "h5", "h6", "section", "header", "footer", "nav"}

    def __init__(self):
        super().__init__()
        self.parts, self.pre, self.skip = [], 0, 0

    def handle_starttag(self, tag, attrs):
        if tag in ("style", "script", "head"):
            self.skip += 1
        if tag == "pre":
            self.pre += 1
        if tag in self.BLOCKS:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag in ("style", "script", "head"):
            self.skip -= 1
        if tag == "pre":
            self.pre -= 1
        if tag in self.BLOCKS:
            self.parts.append("\n")

    def handle_data(self, data):
        if self.skip:
            return
        self.parts.append(data if self.pre else re.sub(r"\s+", " ", data))


def html_text(page):
    parser = _PlainText()
    parser.feed(page)
    parser.close()
    lines = [line.strip() if not line.startswith(" ") else line.rstrip() for line in "".join(parser.parts).split("\n")]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip("\n")


def rust_std_component():
    """The Rust standard library: its COPYRIGHT-library.html (which carries the licenses of the
    third-party crates it is built from) and the two licenses it is offered under."""
    sysroot = run(["rustc", "--print", "sysroot"], cwd=os.path.join(ROOT, "host")).strip()
    version = run(["rustc", "--version"], cwd=os.path.join(ROOT, "host")).split()[1]
    if version != RUST_VERSION:
        die("rustc is %s, rust-toolchain.toml says %s" % (version, RUST_VERSION))
    doc = os.path.join(sysroot, "share", "doc", "rust")
    files = {}
    with open(os.path.join(doc, "COPYRIGHT-library.html"), encoding="utf-8") as f:
        files["COPYRIGHT-library.html"] = html_text(f.read())
    for name in ("Apache-2.0.txt", "MIT.txt"):
        with open(os.path.join(doc, "licenses", name), encoding="utf-8") as f:
            files[name] = f.read()
    return ("Rust standard library", version, "MIT OR Apache-2.0", files)


def rust_components():
    with open(os.path.join(ROOT, "rust-toolchain.toml")) as f:
        if 'channel = "%s"' % RUST_VERSION not in f.read():
            die("rust-toolchain.toml is not Rust %s: update the table in this script" % RUST_VERSION)
    meta = json.loads(run(["cargo", "metadata", "--format-version", "1", "--locked",
                           "--manifest-path", "host/Cargo.toml",
                           "--filter-platform", "x86_64-unknown-linux-gnu"]))
    packages = {p["id"]: p for p in meta["packages"]}
    nodes = {n["id"]: n for n in meta["resolve"]["nodes"]}
    host = meta["resolve"]["root"]
    if host is None or packages[host]["name"] != "runv8-host":
        die("host/Cargo.toml: no runv8-host package")
    seen, todo = set(), [host]
    while todo:
        current = todo.pop()
        if current in seen:
            continue
        seen.add(current)
        if any("proc-macro" in t["kind"] for t in packages[current]["targets"]):
            continue  # runs at build time and is not part of the binary
        for dep in nodes[current]["deps"]:
            if any(k["kind"] is None for k in dep["dep_kinds"]):
                todo.append(dep["pkg"])
    components, missing = [], []
    root_dir = os.path.realpath(ROOT)
    for ident in sorted(seen - {host}, key=lambda i: (packages[i]["name"], packages[i]["version"])):
        package = packages[ident]
        if any("proc-macro" in t["kind"] for t in package["targets"]):
            continue
        manifest = HOST_LIBRARY_MANIFESTS.get(package["name"])
        if (manifest and package["source"] is None
                and package["manifest_path"] == os.path.join(root_dir, manifest)):
            continue  # runv8's own libraries; their dependencies were traversed above
        if package["name"] == "v8":
            if package["version"] != V8_CRATE_VERSION:
                die("host/Cargo.lock has v8 %s, the table here is for %s: update it" % (package["version"], V8_CRATE_VERSION))
            continue  # its license files come from the upstream table
        files = read_package_license_files(os.path.dirname(package["manifest_path"]))
        if not files:
            missing.append("%s %s (%s)" % (package["name"], package["version"], package["license"]))
            continue
        components.append(("Rust crate " + package["name"], package["version"], package["license"] or "", files))
    if missing:
        die("Rust crates without a license file in their package:\n  " + "\n  ".join(missing))
    components.append(rust_std_component())
    return components


def fetch(url, cache):
    path = os.path.join(cache, hashlib.sha256(url.encode()).hexdigest())
    if not os.path.exists(path):
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                data = response.read()
        except OSError as err:
            die("cannot fetch %s: %s" % (url, err))
        if "googlesource" in url:
            data = base64.b64decode(data)
        os.makedirs(cache, exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
    with open(path, "rb") as f:
        return f.read().decode("utf-8", "replace")


def license_files(sources, cache):
    files = {}
    for source in sources:
        if source.startswith("https://"):
            if cache is not None:
                files[source.split("?")[0].rsplit("/", 1)[1]] = fetch(source, cache)
            continue
        with open(os.path.join(ROOT, source), encoding="utf-8") as f:
            text = f.read()
        if source.endswith(".h"):
            match = re.search(r"^ \* [^\n]*\(LICENSE BEGIN\)[^\n]*\n(.*?)^ \* [^\n]*\(LICENSE END\)",
                              text, re.M | re.S)
            if not match:
                die("cannot find the license notice in %s" % source)
            text = "\n".join(line.removeprefix(" *").removeprefix(" ") for line in match[1].splitlines())
        files[os.path.basename(source)] = text
    return files


def upstream_components(cache):
    return [(name, version, spdx, license_files(urls, cache)) for name, version, spdx, urls, _ in UPSTREAM]


def taken_components(cache):
    return [(name, sha[:12], spdx, license_files(sources, cache))
            for name, sha, spdx, _, _, sources, _ in TAKEN]


def unicode_data_component():
    with open(os.path.join(ROOT, "tools/unicode-idna/manifest.json"), encoding="utf-8") as f:
        manifest = json.load(f)

    def read_verified(key):
        entry = manifest[key]
        with open(os.path.join(ROOT, entry["path"]), "rb") as f:
            data = f.read()
        if hashlib.sha256(data).hexdigest() != entry["sha256"]:
            die("%s differs from the SHA-256 in the Unicode data manifest" % entry["path"])
        return data

    read_verified("output")
    license_text = read_verified("license").decode("utf-8")
    return ("Unicode URL data", manifest["unicode_version"], "Unicode-3.0", {"LICENSE.txt": license_text})


def unicode_data_section():
    return (
        "UNICODE DATA GENERATED INTO RUNV8'S OWN SOURCES\n\n"
        "host/src/adapters/workers/url/url_idna_data.js contains data from the Unicode Character\n"
        "Database and the IDNA Mapping Table for Unicode Technical Standard 46. The sources, version\n"
        "and checksums are recorded in tools/unicode-idna/manifest.json. The Unicode license text is below."
    )


def taken_section():
    """What is said of the code in TAKEN, between the component list and the license texts."""
    out = [
        "CODE TAKEN INTO RUNV8'S OWN SOURCES",
        "",
        "These files of runv8-host contain code from other projects. The license texts are below.",
    ]
    for name, sha, spdx, repository, notes, _, files in TAKEN:
        out += ["", "%s, %s, commit %s  [%s]" % (name, repository, sha, spdx), *notes]
        for here, there, what in files:
            if not os.path.isfile(os.path.join(ROOT, here)):
                die("TAKEN names %s, which is not there: update the table in this script" % here)
            out += ["", "  %s, from %s" % (here, there)]
            out += ["    " + line for line in what]
    return "\n".join(out)


def normalize(text):
    return "\n".join(line.rstrip() for line in text.replace("\r\n", "\n").split("\n")).strip("\n")


def component_line(component):
    name, version, spdx, _ = component
    return "  %s %s%s" % (name, version, "  [%s]" % spdx if spdx else "")


def render(components):
    texts, users = {}, {}
    for name, version, _, files in components:
        for filename, text in files.items():
            text = normalize(text)
            key = hashlib.sha256(text.encode()).hexdigest()
            texts[key] = text
            users.setdefault(key, []).append((name, version, filename))
    out = [
        "THIRD-PARTY NOTICES",
        "",
        "runv8 itself is under the Apache License 2.0 (see LICENSE). The runv8 binaries (runv8-manager,",
        "containerd-shim-runv8-v2, runv8-image and runv8-host) contain the third-party software below,",
        "under its own licenses. This file is generated by tools/third-party-notices.py; do not edit it.",
        "",
        "COMPONENTS",
        "",
    ]
    out += [component_line(c) for c in sorted(components, key=lambda c: (c[0], c[1]))]
    out += ["", taken_section(), "", unicode_data_section(), ""]
    for key in sorted(texts, key=lambda k: (sorted(users[k])[0][0], sorted(users[k])[0][2], k)):
        out += ["", RULE, "", "Used by:"]
        out += ["  %s %s (%s)" % u for u in sorted(users[key])]
        out += ["", THIN, "", texts[key]]
    return "\n".join(out) + "\n"


def parse(text):
    """The component lines and the (users, text) blocks of a THIRD_PARTY_NOTICES."""
    head, *blocks = text.split("\n" + RULE + "\n\nUsed by:\n")
    # The list ends at the first empty line.
    lines = set(head.split("\nCOMPONENTS\n\n", 1)[1].split("\n\n", 1)[0].strip("\n").split("\n"))
    parsed = []
    for block in blocks:
        listing, body = block.split("\n" + THIN + "\n", 1)
        users = set()
        for line in listing.strip("\n").split("\n"):
            match = re.match(r"^  (.*) (\S+) \((.*)\)$", line)
            users.add((match.group(1), match.group(2), match.group(3)))
        parsed.append((users, body.strip("\n")))
    return lines, parsed


def check_local(components):
    """The committed file against what the tree and the toolchain give now: the whole component list
    (the rows of the two tables included), what is said of the taken code and generated data, and
    their locally available license texts."""
    with open(os.path.join(ROOT, "THIRD_PARTY_NOTICES")) as f:
        text = f.read()
    lines, blocks = parse(text)
    # The upstream component list is checked here. Its license texts need the network.
    expected = {component_line(c) for c in components} | {component_line((n, v, s, None)) for n, v, s, _, _ in UPSTREAM}
    actual = {line for line in lines if line.strip()}
    problems = ["listed but not in the tree or the tables now: " + l.strip() for l in sorted(actual - expected)]
    problems += ["in the tree or the tables but not listed: " + l.strip() for l in sorted(expected - actual)]
    if "\n\n" + taken_section() + "\n\n" not in text:
        problems.append("what is said of the code taken into runv8's own sources differs from the file")
    if "\n\n" + unicode_data_section() + "\n\n" not in text:
        problems.append("what is said of the generated Unicode data differs from the file")
    for name, version, _, files in components:
        for filename, text in files.items():
            if not any((name, version, filename) in users and body == normalize(text) for users, body in blocks):
                problems.append("the text of %s %s (%s) differs from the file" % (name, version, filename))
    if problems:
        die("THIRD_PARTY_NOTICES is out of date: run tools/third-party-notices.py\n  "
            + "\n  ".join(problems))


def check_archive(path):
    symbols = run(["nm", "--demangle", "--defined-only", "--print-file-name", path]).splitlines()
    problems = []
    for name, _, _, _, signature in UPSTREAM:
        if signature is None:
            print("header-only, not checked: " + name)
            continue
        count = sum(1 for s in symbols if re.search(signature, s))
        print("%-45s %6d symbols" % (name, count))
        if count == 0:
            problems.append("%s is in the table and has no symbol in the archive" % name)
    for name, pattern in ABSENT:
        count = sum(1 for s in symbols if re.search(pattern, s))
        print("%-45s %6d symbols (must be 0)" % (name, count))
        if count:
            problems.append("%s must not be in the archive and has %d symbols" % (name, count))
    if problems:
        die("the V8 table does not match the archive:\n  " + "\n  ".join(problems))


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--check", action="store_true", help="fail if THIRD_PARTY_NOTICES is out of date")
    parser.add_argument("--check-local", action="store_true",
                        help="fail if its component list or its locally available texts are out of date (no network)")
    parser.add_argument("--check-archive", metavar="FILE", help="compare the V8 table with the symbols of librusty_v8.a")
    parser.add_argument("--cache", default=os.path.expanduser("~/.cache/runv8-notices"))
    args = parser.parse_args()
    if args.check_archive:
        check_archive(args.check_archive)
        return
    components = go_components() + rust_components() + [unicode_data_component()]
    components += taken_components(None if args.check_local else args.cache)
    if args.check_local:
        check_local(components)
        return
    components += upstream_components(args.cache)
    text = render(components)
    target = os.path.join(ROOT, "THIRD_PARTY_NOTICES")
    if args.check:
        with open(target) as f:
            if f.read() != text:
                die("THIRD_PARTY_NOTICES is out of date: run tools/third-party-notices.py")
        return
    with open(target, "w") as f:
        f.write(text)
    print("wrote THIRD_PARTY_NOTICES: %d components, %d license texts" % (len(components), text.count("\nUsed by:\n")))


if __name__ == "__main__":
    main()
