// Package webui embeds the built single-page UI so the controller binary can
// serve it without a frontend toolchain at runtime.
package webui

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var files embed.FS

// Dist is the built UI rooted so that paths look like index.html and
// assets/<name>.
func Dist() fs.FS {
	sub, err := fs.Sub(files, "dist")
	if err != nil {
		panic(err)
	}
	return sub
}
