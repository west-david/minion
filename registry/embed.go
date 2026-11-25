// Package registryassets embeds the built-in role templates and prompts so the
// controller can serve a role bundle without a checkout of its own registry.
package registryassets

import (
	"embed"
	"io/fs"
)

//go:embed templates/*.yaml prompts/*.md
var files embed.FS

// FS is the built-in registry content, rooted so that paths look like the
// registry repository: templates/<name>.yaml and prompts/<name>.md.
func FS() fs.FS { return files }
