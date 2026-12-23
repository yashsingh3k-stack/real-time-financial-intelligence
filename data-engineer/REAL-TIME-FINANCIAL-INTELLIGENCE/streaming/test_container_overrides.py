"""Unit tests for container-safe opt-in overrides in run_hardened_stream.py."""

import subprocess
import sys
import types

import pytest


class TestHdfsNamespaceOverride:
    """Tests for _resolve_test_namespace and _validate_base overrides."""

    def test_unset_rejects_non_localhost_authority(self, ths_module, monkeypatch):
        monkeypatch.delenv("TEST_HDFS_NAMESPACE", raising=False)
        with pytest.raises(RuntimeError, match="isolated test namespace"):
            ths_module._validate_base(
                "hdfs://namenode:9000/financial-intelligence/testing/docker-dev"
            )

    def test_valid_authority_override_accepts_descendant(self, ths_module, monkeypatch):
        monkeypatch.setenv(
            "TEST_HDFS_NAMESPACE",
            "hdfs://namenode:9000/financial-intelligence/testing",
        )
        ths_module._validate_base(
            "hdfs://namenode:9000/financial-intelligence/testing/docker-dev"
        )

    def test_override_rejects_namespace_root_and_sibling(self, ths_module, monkeypatch):
        monkeypatch.setenv(
            "TEST_HDFS_NAMESPACE",
            "hdfs://namenode:9000/financial-intelligence/testing",
        )
        for bad_base in (
            "hdfs://namenode:9000/financial-intelligence/testing",
            "hdfs://namenode:9000/financial-intelligence/testing-other/docker-dev",
        ):
            with pytest.raises(RuntimeError, match="isolated test namespace"):
                ths_module._validate_base(bad_base)

    @pytest.mark.parametrize(
        "bad_base",
        [
            "hdfs://localhost:9000/financial-intelligence/million_run/sub",
            "hdfs://namenode:9000/financial-intelligence/million_run",
            "hdfs://namenode:9000/financial-intelligence/million_run/sub",
        ],
    )
    def test_production_path_rejected_on_any_authority(
        self, ths_module, monkeypatch, bad_base
    ):
        monkeypatch.setenv(
            "TEST_HDFS_NAMESPACE",
            "hdfs://namenode:9000/financial-intelligence/testing",
        )
        with pytest.raises(RuntimeError, match="production HDFS base"):
            ths_module._validate_base(bad_base)

    def test_traversal_to_production_rejected(self, ths_module, monkeypatch):
        monkeypatch.setenv(
            "TEST_HDFS_NAMESPACE",
            "hdfs://namenode:9000/financial-intelligence/testing",
        )
        with pytest.raises(RuntimeError, match="isolated test namespace"):
            ths_module._validate_base(
                "hdfs://namenode:9000/financial-intelligence/testing/../million_run/sub"
            )

    @pytest.mark.parametrize(
        "bad_ns",
        [
            "hdfs://namenode:9000/financial-intelligence/million_run",
            "hdfs://namenode:9000/other",
            "hdfs://namenode:9000/financial-intelligence/testing/",
            "hdfs://namenode:9000/financial-intelligence/testing/../million_run",
            "hdfs://namenode/financial-intelligence/testing",
            "http://namenode:9000/financial-intelligence/testing",
            "hdfs://namenode:9000/financial-intelligence/testing?a=1",
            "hdfs://namenode:9000/financial-intelligence/testing#frag",
            "hdfs://namenode:9000/financial-intelligence/testing;p=1",
        ],
    )
    def test_invalid_namespace_override_rejected(
        self, ths_module, monkeypatch, bad_ns
    ):
        monkeypatch.setenv("TEST_HDFS_NAMESPACE", bad_ns)
        with pytest.raises(RuntimeError, match="Invalid TEST_HDFS_NAMESPACE"):
            ths_module._validate_base(
                "hdfs://namenode:9000/financial-intelligence/testing/docker-dev"
            )


class TestKafkaTopicListingOverrides:
    """Tests for TEST_KAFKA_LIST_VIA_PYTHON and KAFKA_TOPICS_SCRIPT overrides."""

    @pytest.mark.parametrize("flag", ["1", "true", "YES", " 1 "])
    def test_python_listing_returns_set_and_closes_client(
        self, ths_module, monkeypatch, flag
    ):
        events = []

        class FakeAdmin:
            def __init__(self, bootstrap_servers, request_timeout_ms):
                events.append(("init", bootstrap_servers, request_timeout_ms))

            def list_topics(self):
                return ["transactions-iso-docker-dev", "transactions-iso-docker-dev"]

            def close(self):
                events.append(("close",))

        fake_mod = types.ModuleType("kafka.admin")
        fake_mod.KafkaAdminClient = FakeAdmin
        monkeypatch.setitem(sys.modules, "kafka.admin", fake_mod)
        monkeypatch.setenv("TEST_KAFKA_LIST_VIA_PYTHON", flag)
        monkeypatch.setenv("TEST_KAFKA_BOOTSTRAP", "kafka:9092")

        assert ths_module._list_kafka_topics() == {"transactions-iso-docker-dev"}
        assert events == [("init", "kafka:9092", 10000), ("close",)]

    def test_python_listing_closes_client_on_error(self, ths_module, monkeypatch):
        closed = []

        class FailingAdmin:
            def __init__(self, bootstrap_servers, request_timeout_ms):
                pass

            def list_topics(self):
                raise ConnectionError("broker unreachable")

            def close(self):
                closed.append(True)

        fake_mod = types.ModuleType("kafka.admin")
        fake_mod.KafkaAdminClient = FailingAdmin
        monkeypatch.setitem(sys.modules, "kafka.admin", fake_mod)
        monkeypatch.setenv("TEST_KAFKA_LIST_VIA_PYTHON", "1")
        monkeypatch.setenv("TEST_KAFKA_BOOTSTRAP", "kafka:9092")

        with pytest.raises(RuntimeError, match="broker unreachable"):
            ths_module._list_kafka_topics()
        assert closed == [True]

    def test_cli_override_and_default_script(self, ths_module, monkeypatch):
        calls = []

        def fake_run(cmd, capture_output, text):
            calls.append(cmd)
            return subprocess.CompletedProcess(
                cmd, 0, stdout="transactions-iso-a\n\ntransactions-iso-b\n", stderr=""
            )

        monkeypatch.setattr(ths_module.subprocess, "run", fake_run)
        monkeypatch.delenv("TEST_KAFKA_LIST_VIA_PYTHON", raising=False)
        monkeypatch.setenv("TEST_KAFKA_BOOTSTRAP", "kafka:9092")

        monkeypatch.setenv("KAFKA_TOPICS_SCRIPT", "/opt/kafka/bin/kafka-topics.sh")
        assert ths_module._list_kafka_topics() == {
            "transactions-iso-a",
            "transactions-iso-b",
        }

        monkeypatch.delenv("KAFKA_TOPICS_SCRIPT", raising=False)
        ths_module._list_kafka_topics()

        assert calls == [
            ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--list"],
            [ths_module.KAFKA_TOPICS_SCRIPT, "--bootstrap-server", "kafka:9092", "--list"],
        ]

    def test_cli_nonzero_exit_raises_runtime_error(self, ths_module, monkeypatch):
        def fake_run(cmd, capture_output, text):
            return subprocess.CompletedProcess(
                cmd, 1, stdout="", stderr="connection refused"
            )

        monkeypatch.setattr(ths_module.subprocess, "run", fake_run)
        monkeypatch.delenv("TEST_KAFKA_LIST_VIA_PYTHON", raising=False)
        monkeypatch.setenv("TEST_KAFKA_BOOTSTRAP", "kafka:9092")

        with pytest.raises(RuntimeError, match="connection refused"):
            ths_module._list_kafka_topics()
