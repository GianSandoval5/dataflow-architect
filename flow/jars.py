import hashlib
from pathlib import Path
from urllib.request import urlopen

HASHES = {
    "delta-spark_2.13": "538511702aae0ef6973a6a70af3d4543c9009f8edbed786a00737e2d3cd7f04e",
    "delta-storage": "9bdb9fb450f1e119eba53feb427f331b0d09072d26485b8273883ad72c9a2e1d",
}


def install():
    Path("jars").mkdir(exist_ok=True)
    for name, expected in HASHES.items():
        with urlopen(
            f"https://repo.maven.apache.org/maven2/io/delta/{name}/4.0.0/{name}-4.0.0.jar",
            timeout=90,
        ) as response:
            jar = response.read()
        if hashlib.sha256(jar).hexdigest() != expected:
            raise ValueError(f"Checksum incorrecto para {name}")
        Path("jars", name + ".jar").write_bytes(jar)


if __name__ == "__main__":
    install()
