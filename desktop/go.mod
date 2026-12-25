module github.com/tejaswankalluri/open-spacefs/desktop

go 1.27.0

toolchain go1.27.5

require (
	github.com/coder/websocket v1.8.14
	github.com/godbus/dbus/v5 v5.2.2
	github.com/tejaswankalluri/open-spacefs v0.0.0-00010101000000-000000000000
	github.com/wailsapp/wails/v3 v3.2.0
)

require (
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/go-ole/go-ole v1.3.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/term v0.46.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

// The app and the command are always built from the same commit.
replace github.com/tejaswankalluri/open-spacefs => ../
