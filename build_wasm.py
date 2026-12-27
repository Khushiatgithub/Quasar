"""Compile the simulator to WebAssembly for the online demo. Needs Emscripten (em++) on the PATH."""
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parent
OUT = ROOT / "web" / "src" / "wasm" / "engine.js"

compiler = shutil.which("em++")
if not compiler:
    sys.exit("em++ was not found. Install Emscripten: https://emscripten.org/docs/getting_started/downloads.html")
OUT.parent.mkdir(parents=True, exist_ok=True)
subprocess.run([compiler, str(ROOT / "src" / "wasm.cpp"), "-o", str(OUT), "-O3", "-std=c++20", "-Wall", "-Wextra",
                "-fexceptions", "-sMODULARIZE", "-sEXPORT_ES6", "-sENVIRONMENT=web,node", "-sALLOW_MEMORY_GROWTH",
                "-sEXPORTED_RUNTIME_METHODS=stringToNewUTF8,UTF8ToString", "-sEXPORTED_FUNCTIONS=_free"], check=True)
print(f"engine.wasm: {OUT.with_suffix('.wasm').stat().st_size / 1024:.0f} KB")
