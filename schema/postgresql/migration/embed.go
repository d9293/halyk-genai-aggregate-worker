// Package migration embeds the SQL migrations into the binary, so the app can
// apply them at startup without any files or tools in the image.
package migration

import "embed"

// FS holds every migration in this directory.
//
//go:embed *.sql
var FS embed.FS
