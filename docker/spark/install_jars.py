"""Verify the Hadoop version and install checksum-pinned S3A/SDK JARs."""
import hashlib
import json
from pathlib import Path
import urllib.request
import pyspark

jars = Path(pyspark.__file__).parent / "jars"
if not (jars / "hadoop-client-api-3.4.2.jar").exists():
    raise RuntimeError("Recheck S3A dependencies for this Hadoop version")
for item in json.loads(Path(__file__).with_name("jars.lock.json").read_text()):
    target = jars / item["url"].rsplit("/", 1)[1]
    temporary = target.with_suffix(".download")
    digest = hashlib.sha256()
    try:
        with urllib.request.urlopen(item["url"], timeout=60) as response, temporary.open("wb") as output:
            while block := response.read(1024 * 1024):
                output.write(block)
                digest.update(block)
        if digest.hexdigest() != item["sha256"]:
            raise RuntimeError(f"Checksum mismatch: {target.name}")
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)
