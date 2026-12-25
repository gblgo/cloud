module github.com/gblgo/cloud/client

go 1.27

require (
	github.com/gblgo/cloud v0.0.0
	github.com/gblgo/gbl/boot v0.0.0
)

require (
	github.com/gblgo/gbl v0.0.0 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
)

// Use the matching workspace checkouts until the modules are released.
replace github.com/gblgo/cloud => ..

replace github.com/gblgo/gbl => ../../gbl

replace github.com/gblgo/gbl/boot => ../../gbl/boot
