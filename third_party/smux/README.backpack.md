# smux v1.5.60

This directory contains the runtime sources from the MIT-licensed smux v1.5.60 Go module. The root Go module uses this local copy so normal builds include fixes to the smux frame loop. The original LICENSE is retained.

The upstream Go module checksum is `h1:LxugALMdZQXOlWFyn3pgs8KS88VwtNgYD6GF1b2Ja7A=`.

The upstream test files are included unchanged. The NUM3 quality workflow runs
the upstream half-close, receive-credit and v2 write regressions against this copy.

BackPack enables `ReadControlWhenFull` on reverse WSSMux data sessions. This allows an ordered control frame to advance when receive capacity is exhausted. Data payloads still wait for receive capacity before allocation. The wire format and advertised receive windows are unchanged.

[Upstream v1.5.60](https://github.com/xtaci/smux/tree/v1.5.60)
