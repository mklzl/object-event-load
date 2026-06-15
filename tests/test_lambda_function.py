import json
import os
import unittest
from unittest.mock import MagicMock, patch

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import common
import status_checker
import submit_handler
import task_store
from providers.aws import events as aws_events
from providers.aliyun import events as aliyun_events
from providers.aliyun import task_store as aliyun_task_store
from providers.gcp import events as gcp_events
from providers.gcp import secrets as gcp_secrets
from providers.gcp import task_store as gcp_task_store


SECRET = {
    "doris": {
        "host": "doris-fe.example.com",
        "port": 9030,
        "user": "load_user",
        "password": "secret",
        "database": "logs",
        "table": "raw_s3_logs",
    },
    "s3": {
        "region": "us-west-2",
        "endpoint": "s3.us-west-2.amazonaws.com",
        "access_key": "AKIAEXAMPLE",
        "secret_key": "secret",
    },
    "load": {
        "format": "CSV",
        "column_separator": ",",
        "line_delimiter": "\n",
        "columns": ["log_time", "level", "message"],
        "timeout": "3600",
        "max_filter_ratio": "0.01",
    },
}


class CommonTest(unittest.TestCase):
    def test_build_label_is_stable_and_valid(self):
        label1 = common.build_label("bucket", "logs/a.csv", "etag")
        label2 = common.build_label("bucket", "logs/a.csv", "etag")

        self.assertEqual(label1, label2)
        self.assertRegex(label1, r"^s3load_[0-9a-f]{32}$")

    @patch.dict(os.environ, {"SECRET_ID": "test"}, clear=True)
    @patch("common.get_secret_string_from_extension")
    def test_load_app_config_from_secret(self, get_secret):
        get_secret.return_value = json.dumps(SECRET)

        config = common.load_app_config()

        self.assertEqual(config.doris.database, "logs")
        self.assertEqual(config.doris.table, "raw_s3_logs")
        self.assertEqual(config.load.columns, ("log_time", "level", "message"))

    def test_build_s3_load_sql(self):
        config = build_test_config()

        sql = common.build_s3_load_sql(config, "bucket", "logs/a.csv", "s3load_abc")

        self.assertIn("LOAD LABEL `logs`.s3load_abc", sql)
        self.assertIn('DATA INFILE("s3://bucket/logs/a.csv")', sql)
        self.assertIn("INTO TABLE `raw_s3_logs`", sql)
        self.assertIn('FORMAT AS "CSV"', sql)
        self.assertIn('LINES TERMINATED BY "\\n"', sql)
        self.assertIn("(`log_time`, `level`, `message`)", sql)
        self.assertIn('"max_filter_ratio" = "0.01"', sql)

    @patch("common.create_doris_connection")
    def test_query_load_status_filters_exact_label(self, create_connection):
        cursor = MagicMock()
        cursor.description = [("Label",), ("State",)]
        cursor.fetchall.return_value = [
            ("s3load_other", "CANCELLED"),
            ("s3load_target", "FINISHED"),
        ]
        connection = MagicMock()
        connection.cursor.return_value.__enter__.return_value = cursor
        create_connection.return_value = connection

        result = common.query_load_status(build_test_config().doris, "s3load_target")

        self.assertEqual(result, {"Label": "s3load_target", "State": "FINISHED"})


class SubmitHandlerTest(unittest.TestCase):
    def test_aws_event_parser_prefers_version_id_for_identity(self):
        event = {
            "Records": [
                {
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": "bucket"},
                        "object": {"key": "logs/a.csv", "eTag": "etag", "versionId": "version-1"},
                    },
                }
            ]
        }

        parsed = aws_events.parse_object_created_events(event)

        self.assertEqual(parsed[0].object_identity, "version-1")

    @patch.dict(os.environ, {"SECRET_ID": "test", "KEY_PREFIX": "logs/", "KEY_SUFFIX": ".csv"}, clear=True)
    @patch("submit_handler.load_app_config")
    @patch("submit_handler.record_submitted_task")
    @patch("submit_handler.submit_load")
    def test_handler_submits_filtered_records(self, submit_load, record_submitted_task, load_config):
        load_config.return_value = build_test_config()
        event = {
            "Records": [
                {
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": "bucket"},
                        "object": {"key": "logs/a.csv", "eTag": "etag"},
                    },
                },
                {
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": "bucket"},
                        "object": {"key": "tmp/a.csv", "eTag": "etag"},
                    },
                },
            ]
        }

        result = submit_handler.handler(event, None)

        self.assertEqual(result["processed"], 1)
        submit_load.assert_called_once()
        record_submitted_task.assert_called_once()

    @patch.dict(os.environ, {"SECRET_ID": "test"}, clear=True)
    @patch("submit_handler.load_app_config")
    @patch("submit_handler.record_submit_failed_task")
    @patch("submit_handler.submit_load")
    def test_handler_records_submit_failed_task(self, submit_load, record_failed, load_config):
        load_config.return_value = build_test_config()
        submit_load.side_effect = RuntimeError("connect failed")
        event = {
            "Records": [
                {
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": "bucket"},
                        "object": {"key": "logs/a.csv", "eTag": "etag"},
                    },
                }
            ]
        }

        with self.assertRaises(RuntimeError):
            submit_handler.handler(event, None)

        record_failed.assert_called_once()


class StatusCheckerTest(unittest.TestCase):
    def test_update_task_from_cancelled_load_status_records_failure(self):
        table = MagicMock()

        with patch("task_store.get_load_task_table", return_value=table):
            result = status_checker.update_task_from_load_status(
                {"label": "s3load_abc"},
                {
                    "Label": "s3load_abc",
                    "State": "CANCELLED",
                    "ErrorMsg": "type mismatch",
                    "URL": "https://example.com/error",
                },
            )

        self.assertEqual(result["status"], "LOAD_FAILED")
        update_kwargs = table.update_item.call_args.kwargs
        self.assertEqual(update_kwargs["Key"], {"label": "s3load_abc"})
        self.assertIn("#status = :status", update_kwargs["UpdateExpression"])
        self.assertEqual(update_kwargs["ExpressionAttributeValues"][":status"], "LOAD_FAILED")
        self.assertEqual(update_kwargs["ExpressionAttributeValues"][":last_error"], "type mismatch")

    def test_update_task_from_finished_load_status_records_success(self):
        table = MagicMock()

        with patch("task_store.get_load_task_table", return_value=table):
            result = status_checker.update_task_from_load_status(
                {"label": "s3load_abc"},
                {"Label": "s3load_abc", "State": "FINISHED"},
            )

        self.assertEqual(result["status"], "FINISHED")
        values = table.update_item.call_args.kwargs["ExpressionAttributeValues"]
        self.assertEqual(values[":status"], "FINISHED")
        self.assertEqual(values[":terminal_next_check_at"], task_store.TERMINAL_NEXT_CHECK_AT)

    @patch.dict(os.environ, {"CHECK_BATCH_SIZE": "10", "SECRET_ID": "test"}, clear=True)
    @patch("status_checker.load_app_config")
    @patch("status_checker.list_due_load_tasks")
    @patch("status_checker.query_load_status")
    @patch("status_checker.update_task_from_load_status")
    def test_status_checker_only_checks_recorded_tasks(
        self,
        update_task,
        query_status,
        list_tasks,
        load_config,
    ):
        config = build_test_config()
        load_config.return_value = config
        list_tasks.return_value = [{"label": "s3load_abc"}]
        query_status.return_value = {"State": "FINISHED"}
        update_task.return_value = {"label": "s3load_abc", "status": "FINISHED"}

        result = status_checker.check_due_tasks()

        self.assertEqual(result["checked"], 1)
        list_tasks.assert_called_once_with(limit=10)
        query_status.assert_called_once_with(config.doris, "s3load_abc")


class TaskStoreTest(unittest.TestCase):
    def test_record_load_task_uses_expression_attribute_names_for_reserved_fields(self):
        table = MagicMock()

        with patch("task_store.get_load_task_table", return_value=table):
            task_store.record_submitted_task(
                config=build_test_config(),
                bucket="bucket",
                key="logs/a.csv",
                object_identity="etag",
                label="s3load_abc",
            )

        kwargs = table.update_item.call_args.kwargs
        self.assertIn("#doris_table = :table_name", kwargs["UpdateExpression"])
        self.assertIn("#bucket = :bucket", kwargs["UpdateExpression"])
        self.assertIn("ADD #submit_attempts :one", kwargs["UpdateExpression"])
        self.assertNotIn("#label =", kwargs["UpdateExpression"])
        self.assertEqual(kwargs["ExpressionAttributeNames"]["#doris_table"], "doris_table")
        self.assertEqual(kwargs["ExpressionAttributeNames"]["#bucket"], "bucket")
        self.assertEqual(kwargs["ExpressionAttributeNames"]["#submit_attempts"], "submit_attempts")

    def test_update_load_task_status_uses_expression_attribute_names_for_counter(self):
        table = MagicMock()

        with patch("task_store.get_load_task_table", return_value=table):
            task_store.update_load_task_status(
                label="s3load_abc",
                status="CHECK_FAILED",
                load_state=None,
                last_error="temporary error",
                next_check_at=123,
            )

        kwargs = table.update_item.call_args.kwargs
        self.assertIn("ADD #check_attempts :one", kwargs["UpdateExpression"])
        self.assertEqual(kwargs["ExpressionAttributeNames"]["#check_attempts"], "check_attempts")

    def test_update_load_task_status_clears_stale_error_fields(self):
        table = MagicMock()

        with patch("task_store.get_load_task_table", return_value=table):
            task_store.update_load_task_status(
                label="s3load_abc",
                status="FINISHED",
                load_state="FINISHED",
                last_error=None,
                next_check_at=None,
                tracking_url=None,
            )

        values = table.update_item.call_args.kwargs["ExpressionAttributeValues"]
        self.assertEqual(values[":last_error"], "")
        self.assertEqual(values[":tracking_url"], "")


class AliyunProviderTest(unittest.TestCase):
    def test_parse_oss_object_created_event(self):
        event = {
            "events": [
                {
                    "eventName": "ObjectCreated:PutObject",
                    "oss": {
                        "bucket": {"name": "bucket"},
                        "object": {"key": "logs/a%20b.csv", "eTag": "etag"},
                    },
                }
            ]
        }

        parsed = aliyun_events.parse_object_created_events(event)

        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0].provider, "aliyun")
        self.assertEqual(parsed[0].bucket, "bucket")
        self.assertEqual(parsed[0].key, "logs/a b.csv")
        self.assertEqual(parsed[0].object_identity, "etag")

    def test_aliyun_record_load_task_writes_provider_fields(self):
        table = MagicMock()

        with patch("providers.aliyun.task_store.get_load_task_table", return_value=table):
            aliyun_task_store.record_submitted_task(
                config=build_test_config(),
                bucket="bucket",
                key="logs/a.csv",
                object_identity="etag",
                label="s3load_abc",
            )

        table.put_task_row.assert_called_once()
        label, attrs = table.put_task_row.call_args.args
        self.assertEqual(label, "s3load_abc")
        self.assertEqual(attrs["provider"], "aliyun")
        self.assertEqual(attrs["object_uri"], "s3://bucket/logs/a.csv")
        self.assertEqual(table.put_task_row.call_args.kwargs["increment_field"], "submit_attempts")

    def test_aliyun_update_status_clears_stale_error_fields(self):
        table = MagicMock()

        with patch("providers.aliyun.task_store.get_load_task_table", return_value=table):
            aliyun_task_store.update_load_task_status(
                label="s3load_abc",
                status="FINISHED",
                load_state="FINISHED",
                last_error=None,
                next_check_at=None,
                tracking_url=None,
            )

        _, attrs = table.put_task_row.call_args.args
        self.assertEqual(attrs["last_error"], "")
        self.assertEqual(attrs["tracking_url"], "")


class GcpProviderTest(unittest.TestCase):
    def test_parse_storage_finalized_event(self):
        event = {
            "type": "google.cloud.storage.object.v1.finalized",
            "data": {
                "bucket": "bucket",
                "name": "logs/a.csv",
                "generation": "12345",
            },
        }

        parsed = gcp_events.parse_object_created_events(event)

        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0].provider, "gcp")
        self.assertEqual(parsed[0].bucket, "bucket")
        self.assertEqual(parsed[0].key, "logs/a.csv")
        self.assertEqual(parsed[0].object_identity, "12345")

    def test_build_secret_version_name(self):
        with patch.dict(os.environ, {"GOOGLE_CLOUD_PROJECT": "project-1"}, clear=True):
            self.assertEqual(
                gcp_secrets.build_secret_version_name("prod-doris-load"),
                "projects/project-1/secrets/prod-doris-load/versions/latest",
            )
            self.assertEqual(
                gcp_secrets.build_secret_version_name("projects/project-1/secrets/prod-doris-load"),
                "projects/project-1/secrets/prod-doris-load/versions/latest",
            )
            self.assertEqual(
                gcp_secrets.build_secret_version_name("projects/project-1/secrets/prod-doris-load/versions/3"),
                "projects/project-1/secrets/prod-doris-load/versions/3",
            )

    def test_gcp_record_load_task_writes_provider_fields(self):
        store = MagicMock()

        with patch("providers.gcp.task_store.get_load_task_store", return_value=store):
            gcp_task_store.record_submitted_task(
                config=build_test_config(),
                bucket="bucket",
                key="logs/a.csv",
                object_identity="generation",
                label="s3load_abc",
            )

        store.put_task_doc.assert_called_once()
        label, attrs = store.put_task_doc.call_args.args
        self.assertEqual(label, "s3load_abc")
        self.assertEqual(attrs["provider"], "gcp")
        self.assertEqual(attrs["object_uri"], "s3://bucket/logs/a.csv")
        self.assertEqual(store.put_task_doc.call_args.kwargs["increment_field"], "submit_attempts")

    def test_gcp_update_status_clears_stale_error_fields(self):
        store = MagicMock()

        with patch("providers.gcp.task_store.get_load_task_store", return_value=store):
            gcp_task_store.update_load_task_status(
                label="s3load_abc",
                status="FINISHED",
                load_state="FINISHED",
                last_error=None,
                next_check_at=None,
                tracking_url=None,
            )

        _, attrs = store.put_task_doc.call_args.args
        self.assertEqual(attrs["last_error"], "")
        self.assertEqual(attrs["tracking_url"], "")


def build_test_config() -> common.AppConfig:
    return common.AppConfig(
        doris=common.DorisConfig(
            host="doris-fe.example.com",
            port=9030,
            user="load_user",
            password="secret",
            database="logs",
            table="raw_s3_logs",
        ),
        s3=common.S3LoadConfig(
            region="us-west-2",
            endpoint="s3.us-west-2.amazonaws.com",
            access_key="AKIAEXAMPLE",
            secret_key="secret",
        ),
        load=common.LoadConfig(
            file_format="CSV",
            column_separator=",",
            line_delimiter="\n",
            columns=("log_time", "level", "message"),
            timeout="3600",
            max_filter_ratio="0.01",
        ),
    )


if __name__ == "__main__":
    unittest.main()
