// Command runv8-image packs one JavaScript module into an OCI image that the
// runv8 task service accepts (/runv8/manifest.json and /runv8/module.js) and writes it
// as an OCI image layout tar, or imports it into k3s's containerd directly.
//
//	runv8-image -t hello:1 -o hello.tar app.js
//	sudo runv8-image -t hello:1 --import app.js
//
// The image has a single uncompressed layer and needs no registry, docker or buildah.
package main

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

const (
	maxModuleBytes = 1 << 20
	manifestJSON   = `{"format_version":1,"entrypoint":"/runv8/module.js","engine_api":"runv8-json-v1"}`
	defaultK3s     = "/usr/local/bin/k3s"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "runv8-image:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("runv8-image", flag.ContinueOnError)
	tag := flags.String("t", "", "image name, e.g. hello:1 (docker.io/library/ is added when no registry is given)")
	out := flags.String("o", "", "write the OCI image layout tar to this file (- for stdout)")
	doImport := flags.Bool("import", false, "import the image into k3s containerd (namespace k8s.io); needs root")
	k3s := flags.String("k3s", defaultK3s, "k3s binary used by --import")
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "usage: runv8-image -t NAME[:TAG] (-o FILE | --import) MODULE.js")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 1 || *tag == "" || (*out == "" && !*doImport) {
		flags.Usage()
		return errors.New("need -t, one module file, and -o or --import")
	}
	module, err := os.ReadFile(flags.Arg(0))
	if err != nil {
		return err
	}
	if len(module) > maxModuleBytes {
		return fmt.Errorf("%s is %d bytes; the runtime accepts at most 1 MiB", flags.Arg(0), len(module))
	}
	name := fullName(*tag)
	image, digest, err := buildLayout(name, module)
	if err != nil {
		return err
	}
	if *out == "-" {
		_, err = os.Stdout.Write(image)
		return err
	}
	if *out != "" {
		if err := os.WriteFile(*out, image, 0o644); err != nil {
			return err
		}
	}
	if *doImport {
		cmd := exec.Command(*k3s, "ctr", "-n", "k8s.io", "images", "import", "-")
		cmd.Stdin = bytes.NewReader(image)
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("k3s ctr images import: %w", err)
		}
	}
	fmt.Printf("%s@%s\n", name, digest)
	return nil
}

// fullName adds the defaults containerd's CRI uses to resolve an image name
// in a Pod spec, so "hello:1" in a manifest finds the imported image.
func fullName(tag string) string {
	if !strings.Contains(tag, ":") && !strings.Contains(tag, "@") {
		tag += ":latest"
	}
	first, _, hasSlash := strings.Cut(tag, "/")
	if !hasSlash {
		return "docker.io/library/" + tag
	}
	if !strings.ContainsAny(first, ".:") && first != "localhost" {
		return "docker.io/" + tag
	}
	return tag
}

type descriptor struct {
	MediaType   string            `json:"mediaType"`
	Digest      string            `json:"digest"`
	Size        int               `json:"size"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

func blob(mediaType string, data []byte) descriptor {
	sum := sha256.Sum256(data)
	return descriptor{MediaType: mediaType, Digest: "sha256:" + hex.EncodeToString(sum[:]), Size: len(data)}
}

// buildLayout returns an OCI image layout tar and the manifest digest.
func buildLayout(name string, module []byte) ([]byte, string, error) {
	epoch := time.Unix(0, 0)
	var layer bytes.Buffer
	tw := tar.NewWriter(&layer)
	entries := []struct {
		name string
		mode int64
		data []byte
	}{
		{"runv8/", 0o755, nil},
		{"runv8/manifest.json", 0o644, []byte(manifestJSON)},
		{"runv8/module.js", 0o644, module},
	}
	for _, e := range entries {
		header := &tar.Header{Name: e.name, Mode: e.mode, ModTime: epoch, Format: tar.FormatPAX}
		if e.data == nil {
			header.Typeflag = tar.TypeDir
		} else {
			header.Typeflag = tar.TypeReg
			header.Size = int64(len(e.data))
		}
		if err := tw.WriteHeader(header); err != nil {
			return nil, "", err
		}
		if _, err := tw.Write(e.data); err != nil {
			return nil, "", err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, "", err
	}
	layerDesc := blob("application/vnd.oci.image.layer.v1.tar", layer.Bytes())

	config, err := json.Marshal(map[string]any{
		"architecture": "amd64",
		"os":           "linux",
		"config":       map[string]any{"Cmd": []string{"/runv8/module.js"}},
		"rootfs":       map[string]any{"type": "layers", "diff_ids": []string{layerDesc.Digest}},
	})
	if err != nil {
		return nil, "", err
	}
	configDesc := blob("application/vnd.oci.image.config.v1+json", config)

	manifest, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"config":        configDesc,
		"layers":        []descriptor{layerDesc},
	})
	if err != nil {
		return nil, "", err
	}
	manifestDesc := blob("application/vnd.oci.image.manifest.v1+json", manifest)
	manifestDesc.Annotations = map[string]string{
		"io.containerd.image.name":          name,
		"org.opencontainers.image.ref.name": name[strings.LastIndex(name, ":")+1:],
	}
	index, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.index.v1+json",
		"manifests":     []descriptor{manifestDesc},
	})
	if err != nil {
		return nil, "", err
	}

	var out bytes.Buffer
	ow := tar.NewWriter(&out)
	files := []struct {
		name string
		data []byte
	}{
		{"oci-layout", []byte(`{"imageLayoutVersion":"1.0.0"}`)},
		{"index.json", index},
		{blobPath(layerDesc), layer.Bytes()},
		{blobPath(configDesc), config},
		{blobPath(manifestDesc), manifest},
	}
	for _, dir := range []string{"blobs/", "blobs/sha256/"} {
		if err := ow.WriteHeader(&tar.Header{Name: dir, Typeflag: tar.TypeDir, Mode: 0o755, ModTime: epoch}); err != nil {
			return nil, "", err
		}
	}
	for _, f := range files {
		if err := ow.WriteHeader(&tar.Header{Name: f.name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(f.data)), ModTime: epoch}); err != nil {
			return nil, "", err
		}
		if _, err := io.Copy(ow, bytes.NewReader(f.data)); err != nil {
			return nil, "", err
		}
	}
	if err := ow.Close(); err != nil {
		return nil, "", err
	}
	return out.Bytes(), manifestDesc.Digest, nil
}

func blobPath(d descriptor) string {
	return "blobs/sha256/" + strings.TrimPrefix(d.Digest, "sha256:")
}
