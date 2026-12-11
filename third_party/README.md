# Third-party code and licenses

## moonbitlang/async 0.22.5 — Apache-2.0

Source: https://github.com/moonbitlang/async
Published module: https://mooncakes.io/docs/moonbitlang/async

The optional `asyncio` package uses the official coroutine runtime and JavaScript
Promise bridge through the dependency declared in `moon.mod`. No async runtime code is copied into
the container core. Node file/network adapters, queues and MCAP operations are
maintained in this repository. The dependency retains its upstream Apache-2.0 license.

The MCAP container, framing, CRC32, indexing, query, transformation and recovery
implementation is maintained in the root package under MIT.

## bikallem/compress 0.3.4 — Apache-2.0

Source: https://github.com/bikallem/compress
Published module: https://mooncakes.io/docs/bikallem/compress

- `internal/lz4` contains the LZ4 frame encoder components and
  `internal/checksum` contains XXH32/XXH64 and their trait definition, adapted
  from the published 0.3.4 sources. They use modern local package manifests;
  the old-format upstream module is no longer a runtime dependency.
- The additional files, upstream paths and original SHA256 values are recorded
  in [runtime-sources.json](runtime-sources.json). Each adapted file carries a
  prominent source/license/change notice. Public MCAP interoperability tests
  continue to check LZ4 and Zstd output against independent implementations.
- The ten implementation files under `internal/zstd/` come from the `zstd`
  package of published version 0.3.4. [zstd-source.json](zstd-source.json)
  records upstream paths, original SHA-256 values and adapter changes. Its
  `file` entries are relative to `internal/zstd/`. The separate regression
  test is outside this source manifest.
- Local changes add bounded block expansion and cumulative output checks,
  enlarge the adapter's permitted window to 64 MiB after preflight validation,
  and encode independent, explicitly offset 128 KiB blocks to keep noisy and large inputs within the format limits.
- Dictionary parsing and block error capture use explicit Result/catch syntax
  supported by both the declared baseline and current compiler; the removed
  `try?` spelling is not required.
- The size-format-3 Huffman literal header decoder uses the specified 18-bit
  regenerated-size field (not bits belonging to the compressed-size field).
  This correction was exercised by a publicly sourced driving recording and
  deterministic libzstd-generated literal blocks.
- The upstream encoder accepts a level argument but does not implement distinct
  level strategies. MoonMCAP therefore offers a fixed Zstd encoding strategy,
  without claiming a configurable level or equivalence to libzstd level 3.

The copyright in this implementation remains with its original contributors.
The license is reproduced in [Apache-2.0.txt](Apache-2.0.txt). Source files retain
the upstream implementation, apart from the documented adapter changes.
Third-party sources are excluded from `tools/count_source.py`.

## bikallem/blit 0.2.2 — Apache-2.0

Source: https://github.com/bikallem/blit
`internal/blit` contains the upstream byte buffer and portable MoonBit copy/fill
helpers. The portable implementation is used on supported backends; no native C
stub is copied or required. Its upstream paths and SHA256 values are included in
`runtime-sources.json`. The upstream module is no longer a runtime dependency.
This adaptation and all other `internal/` runtime sources remain Apache-2.0,
retain upstream attribution, and are excluded from original implementation counts.

## Official Python MCAP reference — MIT

Source: https://github.com/foxglove/mcap
`mcap==1.3.0` is used only to generate synthetic fixtures and validate
interoperability. Python and its LZ4/Zstandard wheels are development tools,
not runtime dependencies of the MoonBit library. Generated fixture tests are
identified as such and excluded from implementation line counts.

## Google Protocol Buffers well-known types

Source: https://github.com/protocolbuffers/protobuf

The serialized descriptor set in `protojson_fixture_test.mbt` includes the
Google Protocol Buffers definitions for `timestamp.proto`, `duration.proto`,
`wrappers.proto`, `struct.proto`, `empty.proto`, `field_mask.proto` and
`any.proto` under `google/protobuf/`. [The generator](../tools/protojson_workflows.py)
collects them alongside three local test definitions. The fixture records
Python protobuf 6.33.0 as its generator. All seven descriptor byte strings
were also matched against protobuf 7.36.2, the local distribution supplying
[the Google copyright notice, conditions and disclaimer](Protobuf-LICENSE.txt).
The Python runtime itself is not bundled.

## ROS 2 CDR test definitions

Source: https://gitlab.com/ternaris/rosbags

The test fixture `cdr_fixture_test.mbt` was generated with rosbags 0.11.0
from the ROS 2 Humble type store. The store carries the notice
“Copyright 2020 - 2025 Ternaris” and the [Apache-2.0 license](Apache-2.0.txt).
[The fixture generator](../tools/cdr_workflows.py) combines a local
`demo/msg/Sample` message with Header, Time, Pose, Point and Quaternion
field definitions, encodes the schema and synthetic data as hex, and checks
an Empty message. Python package sources are not bundled.

See [the distribution inventory](../docs/distribution-provenance.md) for
the inherited fixtures, generated interfaces and separately fetched recordings.
