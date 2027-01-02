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
	"fmt"
	"os"

	"github.com/runv8/runv8/internal/adapters/image"
)

func main() {
	if err := image.Run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "runv8-image:", err)
		os.Exit(1)
	}
}
