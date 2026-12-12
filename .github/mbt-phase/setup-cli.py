# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import sys

path = Path(sys.argv[1])
source = path.read_text()
write = "                writeToJson(filename, jsonObj);"
probe = "\n                globalThis.__fraktorMbtItfEmitted?.(jsonObj.states.length);"
if source.count(write) != 1 or "fraktorMbtItfEmitted" in source:
    raise ValueError(f"{path}: expected the pinned Quint ITF output call")
path.write_text(source.replace(write, write + probe, 1))
