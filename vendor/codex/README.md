# Codex sources in OXv0

These files come from OpenAI Codex release `rust-v0.154.0`, commit
`6b9826e3aa83b1a5947db50f4332cb9c65f1b340`. The upstream
[LICENSE](LICENSE) and [NOTICE](NOTICE) accompany them. [Upstream source](https://github.com/openai/codex/tree/6b9826e3aa83b1a5947db50f4332cb9c65f1b340)

| Local files | Upstream paths | Use in OXv0 |
| --- | --- | --- |
| `stream-parser/src/` | `codex-rs/utils/stream-parser/src/` | The runtime uses the eight original Rust files. The local Cargo manifest names the standalone package and its development dependency. |
| `sandbox/*.sbpl` | `codex-rs/sandboxing/src/` | The macOS tool sandbox includes the two original Seatbelt policy files. |

Run `shasum -a 256 -c SOURCES.sha256` from this directory to verify the
upstream files and notices. The standalone macOS package includes the
notices as `LICENSE.codex` and `NOTICE.codex`. Rendering code is maintained
in the OSOX dependency.
