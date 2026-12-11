// Learn more about moon.mod configuration:
// https://docs.moonbitlang.com/en/latest/toolchain/moon/module.html
//
// To add a dependency, run this command in your terminal:
//   moon add moonbitlang/x
//
// Or manually declare it in `import`, for example:
// import {
//   "moonbitlang/x@0.4.6",
// }

name = "DWS-ai-nb/moonmcap"

version = "0.18.0"

readme = "README.md"

repository = "https://github.com/DWS-ai-nb/moonmcap"

license = "MIT"

keywords = [ "mcap", "robotics", "binary", "logging", "index" ]

preferred_target = "js"

description = "MoonMCAP fork with bounded attachment clipping, validation and unindexed queries"

import {
  "moonbitlang/async@0.20.2",
}
