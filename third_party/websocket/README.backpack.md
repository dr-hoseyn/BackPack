# Gorilla WebSocket in BackPack

The source and upstream tests are from the pinned module
`github.com/gorilla/websocket@v1.5.4-0.20240701034025-d67f41855da4`.
`binary_buffers.go` is BackPack's experimental extension. It keeps the
writer local to a single call and uses Gorilla's existing buffer pool and
frame construction. The WSMux data path negotiates no message compression.

The vendored package documentation uses the repository's gofmt format. The
HTTP CONNECT tests use a dedicated loopback proxy that takes ownership of the
tunnel socket after CONNECT.

Run the upstream and extension tests with:

```sh
cd third_party/websocket
go test -race ./...
```
