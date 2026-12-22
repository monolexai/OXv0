# OX runtime

The runtime owns session history, provider requests and tools. The terminal
exchanges newline-delimited JSON with the engine over RPC. The shared
[OSOX libraries](https://github.com/monolexai/OSOX) handle authentication
and provider transport.

[Build the application](../README.md) · [Command reference](src/initiate/initiate.md) · [Runtime sockets](RUNTIME-SOCKETS.md)
