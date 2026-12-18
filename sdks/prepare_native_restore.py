"""Build the client-side test drivers used by native_restore.py --clients."""
import json
from pathlib import Path
import shutil
import subprocess as sp
import sys


def prepare(path):
    path.mkdir(exist_ok=True, parents=True)
    root = Path(__file__).resolve().parent
    commands = ["cargo", "test", "--locked", "-p", "simpledb-sdk", "--test", "native_generation",
                "--no-run", "--message-format=json"]
    artifacts = sp.check_output(commands, cwd=root.parent, text=True)
    binary = next(o["executable"] for line in artifacts.splitlines()
                  if (o:=json.loads(line)).get("executable") and o["target"]["name"]=="native_generation")
    shutil.copy2(binary, path / "rust")
    sp.run(["go", "test", "-c", "-o", path/"go"], cwd=root/"go", check=True)
    sources = [*(root/"java/src/main/java/io/simpledb/sdk").glob("*.java"),
               root/"java/src/test/java/io/simpledb/sdk/NativeRestoreTest.java"]
    sp.run(["javac", "--release", "17", "-d", path, *sources], check=True)
    sp.run(["node", "--version"], check=True)


if __name__ == "__main__":
    prepare(Path(sys.argv[1]).resolve())
