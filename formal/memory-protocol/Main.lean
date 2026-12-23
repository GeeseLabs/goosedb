-- Copyright 2026 GooseDB Developers
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

import LeanMemoryProtocol.TraceVerifier

def main (args : List String) : IO UInt32 := do
  match args with
  | [] | ["-"] => TraceVerifier.verify (← IO.getStdin)
  | [path] => IO.FS.withFile path .read fun h => TraceVerifier.verify (.ofHandle h)
  | _ => IO.eprintln "usage: trace-verifier [trace.jsonl|-]"; return 2
