#!/usr/bin/env python3
"""Check Spark and Airflow Python/package versions after container recreation."""

import subprocess


def run_compose_exec(service: str, code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            service,
            "python",
            "-c",
            code,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )


def main() -> int:
    code = (
        "import sys, pyspark, pandas, pyarrow, importlib.metadata as md; "
        "packages={d.metadata['Name'].lower():d.version for d in md.distributions()}; "
        "provider=packages.get('apache-airflow-providers-apache-spark','not-applicable'); "
        "print('|'.join(["
        "sys.version.split()[0], pyspark.__version__, "
        "pandas.__version__, pyarrow.__version__, provider"
        "]));"
    )

    spark = run_compose_exec("spark-thrift-1", code)
    airflow = run_compose_exec("airflow-worker", code)
    if spark.returncode:
        print("FAIL Spark runtime: " + spark.stderr.strip())
        return 1
    if airflow.returncode:
        print("FAIL Airflow runtime: " + airflow.stderr.strip())
        return 1

    spark_parts = spark.stdout.strip().split("|")
    airflow_parts = airflow.stdout.strip().split("|")
    if len(spark_parts) != 5 or len(airflow_parts) != 5:
        print("FAIL Python version check: unexpected runtime output")
        return 1

    spark_python, spark_pyspark, spark_pandas, spark_pyarrow, spark_provider = spark_parts
    airflow_python, airflow_pyspark, airflow_pandas, airflow_pyarrow, airflow_provider = airflow_parts

    print(
        f"Spark Python {spark_python}; PySpark {spark_pyspark}; "
        f"pandas {spark_pandas}; pyarrow {spark_pyarrow}; "
        f"provider {spark_provider}"
    )
    print(
        f"Airflow Python {airflow_python}; PySpark {airflow_pyspark}; "
        f"pandas {airflow_pandas}; pyarrow {airflow_pyarrow}; "
        f"provider {airflow_provider}"
    )

    ok = True
    if spark_pyspark != airflow_pyspark:
        print("FAIL PySpark mismatch")
        ok = False
    if spark_pandas != airflow_pandas:
        print("FAIL pandas mismatch")
        ok = False
    if spark_pyarrow != airflow_pyarrow:
        print("FAIL pyarrow mismatch")
        ok = False
    if airflow_provider != "5.3.4":
        print(f"FAIL Spark provider mismatch: {airflow_provider}")
        ok = False
    spark_python_family = ".".join(spark_python.split(".")[:2])
    airflow_python_family = ".".join(airflow_python.split(".")[:2])
    if spark_python_family != airflow_python_family:
        print(
            "FAIL Python mismatch: "
            f"Spark {spark_python}, Airflow {airflow_python}"
        )
        ok = False
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
