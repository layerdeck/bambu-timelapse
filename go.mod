module github.com/openserbia/bambu-timelapse

go 1.27

require (
	github.com/go-chi/chi/v5 v5.3.2
	github.com/joho/godotenv v1.5.1
	github.com/layerdeck/bambu-mqtt v0.1.0
	github.com/prometheus/client_golang v1.24.1
	golang.org/x/image v0.45.0
	golang.org/x/sys v0.48.0
)

require (
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/eclipse/paho.mqtt.golang v1.5.1 // indirect
	github.com/gorilla/websocket v1.5.4-0.20240701034025-d67f41855da4 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/prometheus/client_model v0.6.2 // indirect
	github.com/prometheus/common v0.70.1 // indirect
	github.com/prometheus/procfs v0.21.1 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sync v0.21.0 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

// Remove after publishing github.com/layerdeck/bambu-mqtt v0.1.0: until then
// the module resolves only from a sibling checkout, so CI and the Docker
// build fail on this branch.
replace github.com/layerdeck/bambu-mqtt => ../bambu-mqtt
