# Gorilla WebSocket in BackPack

The source and upstream tests are from the pinned module
`github.com/gorilla/websocket@v1.5.4-0.20240701034025-d67f41855da4`.
`binary_buffers.go` is BackPack's experimental extension. It keeps the
writer local to a single call and uses Gorilla's existing buffer pool and
frame construction. The WSMux data path negotiates no message compression.

Run the upstream and extension tests with:

```sh
cd third_party/websocket
go test -race ./...
```
