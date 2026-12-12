# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import sys

path = Path(sys.argv[1])
source = path.read_text()
write = "(0, fs_1.writeFileSync)(path, jsonStringOfOutputStage(json));"
serialize = "const text = jsonStringOfOutputStage(json);\n    (0, fs_1.writeFileSync)(path, text);\n    return text;"
emit = "                writeToJson(filename, jsonObj);"
probe = (
    "                const text = writeToJson(filename, jsonObj);\n"
    "                if (globalThis.__fraktorMbtItfEmitted) {\n"
    "                    const meta = jsonObj['#meta'];\n"
    "                    const prefix = jsonStringOfOutputStage({ '#meta': meta }).slice(0, -1);\n"
    "                    if (!text.startsWith(prefix + ',')) throw new Error('Unexpected ITF header');\n"
    "                    globalThis.__fraktorMbtItfEmitted(filename, jsonObj.states.length, meta.status,"
    " text.slice(prefix.length));\n"
    "                }"
)
if source.count(write) != 1 or source.count(emit) != 1:
    raise ValueError(f"{path}: expected the pinned Quint ITF output call")
path.write_text(source.replace(write, serialize, 1).replace(emit, probe, 1))
