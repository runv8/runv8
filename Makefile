GO ?= go
CARGO ?= cargo
HOST := host
# VERSION is the product version the Manager, the launcher and the Host carry (runv8-image
# reports none and is not stamped). make takes the source revision and whether the tree had
# changes from git once and gives the same values to Go (-ldflags -X internal/version) and to
# the Host, so every record has the same build string; outside a git checkout both have none.
# By default it is the version CHANGELOG.md starts with, and dev while that is Unreleased or there
# is no CHANGELOG.md; VERSION on make's command line or in its environment replaces it.
ifeq ($(origin VERSION),undefined)
VERSION := dev
ifneq ($(wildcard CHANGELOG.md),)
CHANGELOG_VERSION := $(shell awk '$$1 == "\043\043" { if ($$2 ~ /^([0-9]+[.][0-9]+[.][0-9]+|Unreleased)$$/) print $$2; exit }' CHANGELOG.md)
ifneq ($(filter-out 0,$(.SHELLSTATUS)),)
$(error CHANGELOG.md was not read; set VERSION)
endif
ifeq ($(CHANGELOG_VERSION),)
$(error the first heading of CHANGELOG.md was not read as a version or Unreleased; set VERSION)
endif
VERSION := $(CHANGELOG_VERSION:Unreleased=dev)
endif
endif
# Only of a checkout of this tree itself (a copy inside another repository has none), and only when
# git can also say whether it has changes.
GIT_STATE := $(shell prefix=$$(git rev-parse --show-prefix 2>/dev/null) && [ -z "$$prefix" ] && \
	head=$$(git rev-parse --verify HEAD 2>/dev/null) && changes=$$(git status --porcelain --untracked-files=normal 2>/dev/null) && \
	echo "$$head $${changes:+1}")
REVISION := $(word 1,$(GIT_STATE))
DIRTY := $(word 2,$(GIT_STATE))
# The recipe reads the version from the environment only, so its check sees the bytes the build gets.
export RUNV8_BUILD_VERSION := $(VERSION)
VERSION_PKG := github.com/runv8/runv8/internal/version

# Clippy's lints that the Host's source still trips (13 places in src/, counted at the
# time this target was added); every other clippy warning fails `make check`. Drop an
# -A flag when its last place is fixed, so a lint, once clean, stays clean.
CLIPPY_ALLOWED := -A clippy::too_many_arguments -A clippy::explicit_auto_deref -A clippy::collapsible_if -A clippy::let_and_return

# make (or make build) builds everything deploy/install.sh installs: the Go
# binaries without local paths (-trimpath) and the Host as a release build.
.PHONY: build
build:
	@LC_ALL=C; case "$$RUNV8_BUILD_VERSION" in ''|*[!A-Za-z0-9._-]*) false;; esac && [ $${#RUNV8_BUILD_VERSION} -le 40 ] || \
		{ echo 'make: VERSION must be 1 to 40 characters of A-Z a-z 0-9 . _ -' >&2; exit 1; }
	mkdir -p bin
	$(GO) build -trimpath -ldflags "-X $(VERSION_PKG).Version=$$RUNV8_BUILD_VERSION -X $(VERSION_PKG).Revision=$(REVISION) -X $(VERSION_PKG).Dirty=$(DIRTY)" -o bin/ ./cmd/runv8-manager ./cmd/containerd-shim-runv8-v2
	$(GO) build -trimpath -o bin/ ./cmd/runv8-image
	RUNV8_HOST_VERSION="$$RUNV8_BUILD_VERSION" RUNV8_HOST_SOURCE_REVISION="$(REVISION)" RUNV8_HOST_SOURCE_DIRTY="$(DIRTY)" $(CARGO) build --release --locked --manifest-path $(HOST)/Cargo.toml --target-dir $(HOST)/target --bin runv8-host
	install -m 0755 $(HOST)/target/release/runv8-host bin/runv8-host

# make check is what CI runs, and what to run before sending a change: the static gate
# (tools/gate.sh: gofmt of every Go file git knows, build and vet of all the Go packages, the
# import boundaries, the shell syntax of the installer, cargo check, the module path, and the checks on
# recover() and defer), whether THIRD_PARTY_NOTICES still lists the Go modules, Rust crates and V8
# components the binaries are built from (and has the texts of the first two), and the Host's clippy.
# Like make build it needs RUSTY_V8_ARCHIVE (or a network to fetch rusty_v8). It stops at the first
# failing step.
.PHONY: check
check:
	sh tools/gate.sh
	python3 -I tools/third-party-notices.py --check-local
	$(CARGO) clippy --locked --workspace --all-targets --manifest-path $(HOST)/Cargo.toml --target-dir $(HOST)/target -- -D warnings $(CLIPPY_ALLOWED)
