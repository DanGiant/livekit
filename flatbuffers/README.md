# Cascading relay FlatBuffers

Schema for node-to-node TCP cascading (`RelayEnvelope`).

## Generate Go bindings

Requires `flatc` **v24.12.23** (matches `github.com/google/flatbuffers`).

```bash
mage InstallFlatc          # optional: download into tools/bin/flatc
mage GenerateFlatbuffers   # writes pkg/rtc/relaylink/fbs
mage CheckFlatbuffers      # fails if committed code drifts from schema
```

Or set `FLATC=/path/to/flatc` if the compiler is installed elsewhere.
