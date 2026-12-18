package web

import _ "embed"

// IndexHTML is the single-file visual debugger served at GET /.
//
//go:embed index.html
var IndexHTML []byte

// PlaygroundHTML is the split-screen dual-Postgres view served by cmd/playground.
//
//go:embed playground.html
var PlaygroundHTML []byte

// SandboxHTML is the full 6-table two-Postgres split-screen debugger served by cmd/sandbox.
//
//go:embed sandbox.html
var SandboxHTML []byte
