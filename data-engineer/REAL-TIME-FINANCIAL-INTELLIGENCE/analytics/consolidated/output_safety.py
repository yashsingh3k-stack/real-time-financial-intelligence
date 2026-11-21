
"""Non-destructive output path validation and publishing helpers."""

import ctypes
import errno
import os
import subprocess
import uuid


HDFS_BIN = os.environ.get("HDFS_BIN", "/usr/local/hadoop/bin/hdfs")


def _is_hdfs(path):
    return path.startswith("hdfs://")


def _local_path(path):
    if path.startswith("file://"):
        return path[7:]
    if path.startswith("file:"):
        return path[5:]
    return path


def _run_hdfs(args):
    return subprocess.run(
        [HDFS_BIN, "dfs", *args],
        capture_output=True,
        text=True,
    )


def path_exists(path):
    """Check path existence; distinguish missing paths from HDFS errors."""
    if not _is_hdfs(path):
        return os.path.lexists(_local_path(path))

    result = _run_hdfs(["-test", "-e", path])

    if result.returncode == 0:
        return True

    if result.returncode == 1:
        error = (result.stderr or result.stdout or "").strip().lower()
        missing_indicators = (
            "no such file or directory",
            "file does not exist",
            "path does not exist",
        )
        if not error or any(term in error for term in missing_indicators):
            return False

    raise RuntimeError(
        f"Could not safely determine HDFS path existence for {path!r}: "
        f"exit_code={result.returncode}, "
        f"error={result.stderr.strip() or result.stdout.strip()}"
    )


def make_staging_path(final_path, run_id=None):
    """Generate a unique sibling staging path without creating it."""
    run_id = run_id or uuid.uuid4().hex

    if _is_hdfs(final_path):
        parent, name = final_path.rsplit("/", 1)
        if not name:
            raise ValueError("Final output path must not be a filesystem root")
        return f"{parent}/.{name}.staging.{run_id}"

    local = _local_path(final_path)
    parent = os.path.dirname(os.path.abspath(local))
    name = os.path.basename(os.path.normpath(local))

    if not name:
        raise ValueError("Final output path must not be a filesystem root")

    return os.path.join(parent, f".{name}.staging.{run_id}")


def prepare_output_paths(final_path, run_id=None):
    """Validate final and staging paths; create neither."""
    if path_exists(final_path):
        raise FileExistsError(
            f"Refusing to write: final output already exists: {final_path}"
        )

    staging_path = make_staging_path(final_path, run_id=run_id)

    if path_exists(staging_path):
        raise FileExistsError(
            f"Refusing to write: staging path already exists: {staging_path}"
        )

    return staging_path



def publish_staging(staging_path, final_path, spark=None):
    """
    Publish verified staging output without overwriting an existing path.
    Local: Linux renameat2(RENAME_NOREPLACE).
    HDFS: Hadoop FileContext.rename() without OVERWRITE.
    """
    if _is_hdfs(final_path) != _is_hdfs(staging_path):
        raise ValueError("Staging and final paths must use the same filesystem")

    if path_exists(final_path):
        raise FileExistsError(
            f"Refusing to publish: final output already exists: {final_path}"
        )

    if not path_exists(staging_path):
        raise FileNotFoundError(
            f"Cannot publish: staging path does not exist: {staging_path}"
        )

    if _is_hdfs(final_path):
        if spark is None:
            raise ValueError("Spark session is required for safe HDFS publication")

        try:
            jvm = spark.sparkContext._jvm
            conf = spark.sparkContext._jsc.hadoopConfiguration()
            uri = jvm.java.net.URI(final_path)

            file_context = (
                jvm.org.apache.hadoop.fs.FileContext.getFileContext(uri, conf)
            )

            source = jvm.org.apache.hadoop.fs.Path(staging_path)
            destination = jvm.org.apache.hadoop.fs.Path(final_path)

            # Hadoop FileContext.rename requires the Rename varargs array.
            # An empty array means no OVERWRITE option.
            rename_options = spark.sparkContext._gateway.new_array(
                jvm.org.apache.hadoop.fs.Options.Rename, 0
            )
            file_context.rename(source, destination, rename_options)

        except Exception as exc:
            message = str(exc)
            if "FileAlreadyExistsException" in message:
                raise FileExistsError(
                    f"Refusing to publish over existing output: {final_path}"
                ) from exc

            raise RuntimeError(
                f"Safe HDFS publication failed; staging preserved: {message}"
            ) from exc

    else:
        source = _local_path(staging_path)
        destination = _local_path(final_path)

        if os.path.dirname(os.path.abspath(source)) != os.path.dirname(
            os.path.abspath(destination)
        ):
            raise ValueError("Local staging and final paths must be siblings")

        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = getattr(libc, "renameat2", None)

        if renameat2 is None:
            raise NotImplementedError(
                "Safe local publishing requires Linux renameat2"
            )

        renameat2.argtypes = [
            ctypes.c_int, ctypes.c_char_p,
            ctypes.c_int, ctypes.c_char_p,
            ctypes.c_uint,
        ]
        renameat2.restype = ctypes.c_int

        result = renameat2(
            -100, os.fsencode(source),
            -100, os.fsencode(destination),
            1,
        )

        if result != 0:
            error_number = ctypes.get_errno()
            if error_number == errno.EEXIST:
                raise FileExistsError(
                    f"Refusing to publish over existing output: {final_path}"
                )
            raise OSError(error_number, os.strerror(error_number), destination)

    if not path_exists(final_path):
        raise RuntimeError(
            f"Publish returned, but final path is not visible: {final_path}"
        )

    if path_exists(staging_path):
        raise RuntimeError(
            f"Staging path still exists after publish: {staging_path}"
        )

    return final_path
