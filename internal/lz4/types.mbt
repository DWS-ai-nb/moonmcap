// Derived from bikallem/compress 0.3.4, Apache-2.0.
// Adapted into a portable internal package; see third_party/README.md.

///|
/// LZ4 compression error type.
#derive(Show)
#warnings("-deprecated_syntax")
pub(all) suberror Lz4Error {
  InvalidHeader(String)
  CorruptData(String)
  ChecksumMismatch(expected~ : UInt32, got~ : UInt32)
  ContentSizeMismatch
  UnexpectedEOF
}

///|
/// Encoder signals — returned by Deflater::encode().
#derive(Show)
#warnings("-deprecated_syntax")
pub(all) enum Encode {
  /// Input consumed. Call encode(Some(more)) or encode(None) to finish.
  Ok
  /// Produced output. Consume it, then call encode() again with same arg.
  Data(BytesView)
  /// Final output flushed. Encoding complete.
  End
  /// Unrecoverable error.
  Error(Lz4Error)
}

///|
/// Decoder signals — returned by Inflater::decode().
#derive(Show)
#warnings("-deprecated_syntax")
pub(all) enum Decode {
  /// Need input. Call src(bytes) then decode() again.
  Await
  /// Produced output. Consume it, then decode() again.
  Data(BytesView)
  /// Stream complete.
  End
  /// Unrecoverable format error.
  Error(Lz4Error)
}

///|
/// LZ4 frame magic number.
const LZ4_FRAME_MAGIC : UInt32 = 0x184D2204_U

///|
/// Minimum match length in LZ4.
const MIN_MATCH : Int32 = 4

///|
/// Hash table size for compression (power of 2).
const LZ4_HASH_SIZE : Int32 = 1 << 14

///|
const LZ4_HASH_MASK : Int32 = LZ4_HASH_SIZE - 1

///|
/// Maximum block sizes by index (from frame descriptor BD byte).
/// Index 4=64KB, 5=256KB, 6=1MB, 7=4MB
let max_block_sizes : FixedArray[Int32] = [
  0, 0, 0, 0, 65536, 262144, 1048576, 4194304,
]

///|
/// Default max block size index (4 = 64KB).
const DEFAULT_BLOCK_MAX_SIZE_ID : Int32 = 4

///|
pub extend Decode with Show::{to_string, output}

///|
pub extend Encode with Show::{to_string, output}

///|
pub extend Lz4Error with Show::{to_string, output}
