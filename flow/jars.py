import hashlib
from pathlib import Path
from urllib.request import urlopen

HASHES = {
    "delta-spark_2.13": "538511702aae0ef6973a6a70af3d4543c9009f8edbed786a00737e2d3cd7f04e",
    "delta-storage": "9bdb9fb450f1e119eba53feb427f331b0d09072d26485b8273883ad72c9a2e1d",
}


STREAM = {
    "org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1.jar": "a9c5366a61087e7e7ff903c3dc160e80b33d2ea04d365e0795cc4a58befc3a16",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1.jar": "adaf5b803fdffc4d8d95dad73c11d26f991e590d81ce1b31aa429595aa1c4733",
    "org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar": "7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9",
    "org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar": "6d3bd18df8410f3e31b031aca582cc109342358a62a2759ebd0c4cdf30d06f8b",
}


def install():
    Path("jars").mkdir(exist_ok=True)
    deps = {
        f"io/delta/{name}/4.0.0/{name}-4.0.0.jar": (name + ".jar", sha)
        for name, sha in HASHES.items()
    }
    deps.update({path: (path.split("/")[-1], sha) for path, sha in STREAM.items()})
    for path, (filename, expected) in deps.items():
        with urlopen(
            f"https://repo.maven.apache.org/maven2/{path}", timeout=90
        ) as response:
            jar = response.read()
        if hashlib.sha256(jar).hexdigest() != expected:
            raise ValueError(f"Checksum incorrecto para {filename}")
        Path("jars", filename).write_bytes(jar)


if __name__ == "__main__":
    install()
