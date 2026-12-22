# Runtime consumer socket configuration

Root RPC binding and the optional supervisor must use OSOX's checked runtime
socket APIs. `OX_RUNTIME_SOCKET_DIR` selects the IPC directory independently
of coding-agent data and authentication paths. An absent override preserves
the legacy directory; an invalid explicit directory or oversized bind path
returns an actionable error. Do not move data/auth or spoof account HOME.

The shared contract is owned by OSOX `RUNTIME-SOCKETS.md`; consume its immutable
accepted revision instead of duplicating the resolver. Native listener custody,
root names, birth identity, departed-only cleanup and journal writer leases
remain unchanged. A configuration change affects fresh processes; existing
roots retain their original endpoints.

Affected functional cells are F001/F002 native interactive startup and F016
the subsequent actual xAI turn. The installed private C New failure was a real
126-byte Darwin socket path, despite successful stdio one-shot model acceptance.
Shared source/fixtures, runtime consumer checks, coherent product delivery and
installed private recovery each need separate evidence before these cells close.
