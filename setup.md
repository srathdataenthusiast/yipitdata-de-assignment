# Local Environment Setup

This guide prepares the YipitData pipeline for local execution on macOS, Linux or Windows (via WSL2). Spark runs in local mode; no remote Spark cluster, Docker, Hadoop installation or database server is required.

## 1. Prerequisites

| Component | Recommended configuration |
| --- | --- |
| Python | 3.11.x |
| Java | JDK 17 (64-bit, matching your OS and CPU architecture) |
| PySpark | 3.5.8, installed through `requirements.txt` |
| Git | For obtaining the repository |
| Memory | 8 GB RAM or more recommended |
| Internet | Required for the initial dependency installation and, if used, the first embedding model download |

Install Python 3.11 from [python.org](https://www.python.org/downloads/) or your operating system's package manager. Install Java 17 using one of the options below. For Java installers, see [Eclipse Temurin](https://adoptium.net/temurin/releases/?version=17).

## 2. Configure Java for your operating system

### macOS (Intel or Apple Silicon)

Install a JDK 17 package appropriate for your machine, then open Terminal:

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
```

### Linux (Ubuntu/Debian)

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
```

If multiple JDKs are installed, ensure `javac` resolves to JDK 17 before deriving `JAVA_HOME`, or set `JAVA_HOME` to your JDK 17 installation directory explicitly. Other Linux distributions can use their own package manager or a Temurin installer.

### Windows 10/11 (WSL2 recommended)

Run PowerShell as administrator if WSL is not already installed:

```powershell
wsl --install -d Ubuntu
```

Restart if prompted, launch Ubuntu, and follow the Linux instructions above. Install Python 3.11 inside Ubuntu as well. Keep the repository and virtual environment inside the WSL Linux filesystem (for example, under `~/projects`) rather than reusing a Windows Python environment.

The remaining steps run inside macOS Terminal, Linux Terminal or the WSL Ubuntu shell. Native Windows Spark setup is not covered by this guide.

## 3. Create the Python environment

Open a terminal in the repository root (the directory containing `pyproject.toml` and `requirements.txt`). If using WSL, obtain a fresh copy of the repository inside WSL first.

```bash
python3.11 --version
python3.11 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m pip install -e .
```

`requirements.txt` should include `pyspark==3.5.8` alongside the project's other dependencies. The editable installation makes the `arr-pipeline` entry point available in the active environment.

Set Spark to use the same interpreter as the active virtual environment:

```bash
export PYSPARK_PYTHON="$(command -v python)"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
```

These environment variables apply to the current terminal session. When opening a new terminal, activate `.venv` and repeat the applicable Java and PySpark environment exports. Do not copy another machine's `.venv` directory.

## 4. Verify the installation

```bash
java -version
python --version
python -m pip show pyspark
python -m pip check
```

Run a minimal Spark job to verify the JVM, local Spark execution and Python workers:

```bash
python - <<'PY'
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("YipitData-SetupCheck")
    .master("local[2]")
    .getOrCreate()
)
try:
    print("Spark version:", spark.version)
    spark.range(5).show()
    assert spark.sparkContext.parallelize([1, 2, 3], 2).map(lambda x: x + 1).collect() == [2, 3, 4]
    print("Spark environment check: PASSED")
finally:
    spark.stop()
PY
```

Expected: Spark reports version `3.5.8`, displays five rows (0 through 4), and prints `Spark environment check: PASSED`.

Verify that the project entry point is installed:

```bash
arr-pipeline --help
```

The smoke test verifies the runtime, not end-to-end pipeline correctness. Use the project README for input placement, pipeline execution and output verification instructions.

## 5. Troubleshooting

| Symptom | What to check |
| --- | --- |
| `JAVA_GATEWAY_EXITED` or Java not found | Verify `JAVA_HOME`, `java -version` and that JDK 17 matches the machine architecture. |
| Python worker version mismatch | Activate `.venv` and set `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to its Python executable. |
| Local hostname or bind-address error | For local-mode execution only, try `export SPARK_LOCAL_IP=127.0.0.1`, then rerun the smoke test. |
| `arr-pipeline: command not found` | Activate the virtual environment and run `python -m pip install -e .` from the repository root. |
| Dependency installation fails | Check Python version, available disk space, network access and package availability for your OS/CPU. |

## References

- [Apache Spark 3.5.8 — PySpark installation](https://spark.apache.org/docs/3.5.8/api/python/getting_started/install.html)
- [PySpark 3.5.8 on PyPI](https://pypi.org/project/pyspark/3.5.8/)

This guide targets macOS, Linux and Windows via WSL2 with the prerequisites above. Compatibility should be confirmed with the smoke test on the reviewer's machine.
