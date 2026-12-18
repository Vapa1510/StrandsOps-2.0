"""Festive Commerce SQS Order Worker for StrandsOps 2.0.

Long-polls Amazon SQS (`strandops-festive-orders`), performs idempotent
conditional writes into DynamoDB (`strandops-orders`), emits structured JSON
logs and CloudWatch metrics, extends message visibility during processing,
and supports a controlled `WORKER_FAULT_MODE=faulty` deployment mode for
autonomous rollback validation.
"""
from __future__ import annotations

import json
import os
import signal
import socket
import sys
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable, Dict, Optional

import boto3
from botocore.exceptions import ClientError


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def emit_log(level: str, message: str, **fields: Any) -> None:
    payload = {
        "timestamp": utc_now_iso(),
        "level": level.upper(),
        "service": "festive-order-worker",
        "worker_id": fields.pop("worker_id", socket.gethostname()),
        "worker_revision": os.getenv("WORKER_REVISION", "v1-healthy"),
        "message": message,
        **fields,
    }
    print(json.dumps(payload, default=str), flush=True)


class OrderWorker:
    """SQS -> DynamoDB order processor with idempotency and graceful shutdown."""

    def __init__(
        self,
        queue_url: str,
        orders_table_name: str,
        region_name: Optional[str] = None,
        sqs_client: Any = None,
        dynamodb_resource: Any = None,
        cw_client: Any = None,
        fault_mode: Optional[str] = None,
        process_delay_ms: Optional[int] = None,
        visibility_timeout: int = 60,
        emit_cw_metrics: bool = True,
    ) -> None:
        self.queue_url = queue_url
        self.orders_table_name = orders_table_name
        self.region = region_name or os.getenv("AWS_REGION", "us-east-1")
        self.fault_mode = (fault_mode or os.getenv("WORKER_FAULT_MODE", "healthy")).strip().lower()
        self.process_delay_ms = (
            process_delay_ms
            if process_delay_ms is not None
            else int(os.getenv("WORKER_PROCESS_DELAY_MS", "450"))
        )
        self.visibility_timeout = visibility_timeout
        self.emit_cw_metrics = emit_cw_metrics
        self.worker_id = f"{socket.gethostname()}-{os.getpid()}"
        self.worker_revision = os.getenv("WORKER_REVISION", "v1-healthy")

        session = boto3.Session(region_name=self.region)
        self.sqs = sqs_client or session.client("sqs")
        ddb = dynamodb_resource or session.resource("dynamodb")
        self.table = ddb.Table(self.orders_table_name)
        self.cw = cw_client or session.client("cloudwatch")
        self.stop_event = threading.Event()

    def _publish_metrics(
        self,
        processed: int = 0,
        errors: int = 0,
        latency_ms: float = 0.0,
    ) -> None:
        if not self.emit_cw_metrics:
            return
        metric_data = [
            {
                "MetricName": "OrdersProcessed",
                "Dimensions": [{"Name": "Service", "Value": "festive-order-worker"}],
                "Value": float(processed),
                "Unit": "Count",
            },
            {
                "MetricName": "OrderProcessingErrors",
                "Dimensions": [{"Name": "Service", "Value": "festive-order-worker"}],
                "Value": float(errors),
                "Unit": "Count",
            },
        ]
        if latency_ms > 0:
            metric_data.append(
                {
                    "MetricName": "ProcessingLatencyMs",
                    "Dimensions": [{"Name": "Service", "Value": "festive-order-worker"}],
                    "Value": float(latency_ms),
                    "Unit": "Milliseconds",
                }
            )
        try:
            self.cw.put_metric_data(Namespace="StrandsOps/FestiveOrders", MetricData=metric_data)
        except Exception as exc:
            emit_log("WARN", "Failed to publish CloudWatch custom metrics", error=str(exc), worker_id=self.worker_id)

    def _start_visibility_heartbeat(self, receipt_handle: str) -> tuple[threading.Event, threading.Thread]:
        done = threading.Event()
        interval = max(5, self.visibility_timeout // 3)

        def _beat() -> None:
            while not done.wait(timeout=interval):
                if self.stop_event.is_set():
                    break
                try:
                    self.sqs.change_message_visibility(
                        QueueUrl=self.queue_url,
                        ReceiptHandle=receipt_handle,
                        VisibilityTimeout=self.visibility_timeout,
                    )
                except Exception as exc:
                    emit_log("WARN", "Visibility extension failed", error=str(exc), worker_id=self.worker_id)
                    break

        t = threading.Thread(target=_beat, daemon=True)
        t.start()
        return done, t

    def _parse_order(self, raw_body: str) -> Dict[str, Any]:
        payload = json.loads(raw_body)
        if not isinstance(payload, dict) or not payload.get("order_id"):
            raise ValueError("Order payload must be a JSON object with 'order_id'")
        return payload

    def _persist_completed_order(self, order: Dict[str, Any], latency_ms: float) -> str:
        """Conditionally mark an order COMPLETED unless already COMPLETED (idempotent)."""
        order_id = str(order["order_id"])
        now = utc_now_iso()
        try:
            self.table.update_item(
                Key={"order_id": order_id},
                UpdateExpression=(
                    "SET #st = :completed, processed_at = :now, updated_at = :now, "
                    "worker_id = :wid, worker_revision = :rev, processing_latency_ms = :lat, "
                    "run_id = if_not_exists(run_id, :run_id), "
                    "product = if_not_exists(product, :product), "
                    "quantity = if_not_exists(quantity, :qty), "
                    "amount_inr = if_not_exists(amount_inr, :amt), "
                    "created_at = if_not_exists(created_at, :created)"
                ),
                ConditionExpression="attribute_not_exists(#st) OR #st <> :completed",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={
                    ":completed": "COMPLETED",
                    ":now": now,
                    ":wid": self.worker_id,
                    ":rev": self.worker_revision,
                    ":lat": Decimal(str(round(latency_ms, 2))),
                    ":run_id": str(order.get("run_id", "manual")),
                    ":product": str(order.get("product", "Festive Gift Box")),
                    ":qty": int(order.get("quantity", 1)),
                    ":amt": Decimal(str(order.get("amount_inr", 1499))),
                    ":created": str(order.get("created_at", now)),
                },
            )
            return "COMPLETED"
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "ConditionalCheckFailedException":
                return "ALREADY_COMPLETED"
            raise

    def _record_failed_attempt(self, order: Dict[str, Any], error_type: str, error_msg: str) -> None:
        order_id = str(order["order_id"])
        now = utc_now_iso()
        try:
            self.table.update_item(
                Key={"order_id": order_id},
                UpdateExpression=(
                    "SET #st = :failed, updated_at = :now, "
                    "last_error_type = :etype, last_error_message = :emsg, "
                    "worker_revision = :rev "
                    "ADD error_attempts :one"
                ),
                ConditionExpression="attribute_not_exists(#st) OR #st <> :completed",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={
                    ":failed": "FAILED",
                    ":completed": "COMPLETED",
                    ":now": now,
                    ":etype": error_type,
                    ":emsg": error_msg[:240],
                    ":rev": self.worker_revision,
                    ":one": 1,
                },
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code != "ConditionalCheckFailedException":
                emit_log("WARN", "Failed to update order error state", order_id=order_id, error=str(exc))

    def process_message(self, message: Dict[str, Any]) -> bool:
        """Process a single SQS message. Returns True if persisted & deleted, False on error."""
        started = time.perf_counter()
        receipt_handle = message.get("ReceiptHandle", "")
        message_id = message.get("MessageId", "unknown")
        hb_done, hb_thread = self._start_visibility_heartbeat(receipt_handle)
        try:
            order = self._parse_order(message.get("Body", ""))
            order_id = str(order["order_id"])
            run_id = str(order.get("run_id", "manual"))

            if self.process_delay_ms > 0:
                time.sleep(self.process_delay_ms / 1000.0)

            if self.fault_mode == "faulty":
                err_msg = (
                    f"FestiveCheckoutTaxEngineError: GST rate lookup failed for revision "
                    f"{self.worker_revision} on order {order_id}"
                )
                latency_ms = (time.perf_counter() - started) * 1000.0
                self._record_failed_attempt(order, "FestiveCheckoutTaxEngineError", err_msg)
                emit_log(
                    "ERROR",
                    err_msg,
                    error_type="FestiveCheckoutTaxEngineError",
                    order_id=order_id,
                    run_id=run_id,
                    sqs_message_id=message_id,
                    latency_ms=round(latency_ms, 2),
                    worker_id=self.worker_id,
                )
                self._publish_metrics(processed=0, errors=1, latency_ms=latency_ms)
                return False

            latency_ms = (time.perf_counter() - started) * 1000.0
            outcome = self._persist_completed_order(order, latency_ms)

            # Delete SQS message ONLY after DynamoDB persistence is confirmed
            self.sqs.delete_message(QueueUrl=self.queue_url, ReceiptHandle=receipt_handle)

            emit_log(
                "INFO",
                f"Order {order_id} persisted ({outcome})",
                order_id=order_id,
                run_id=run_id,
                outcome=outcome,
                latency_ms=round(latency_ms, 2),
                sqs_message_id=message_id,
                worker_id=self.worker_id,
            )
            processed_count = 1 if outcome == "COMPLETED" else 0
            self._publish_metrics(processed=processed_count, errors=0, latency_ms=latency_ms)
            return True

        except Exception as exc:
            latency_ms = (time.perf_counter() - started) * 1000.0
            emit_log(
                "ERROR",
                f"Unhandled order processing exception: {type(exc).__name__}: {exc}",
                error_type=type(exc).__name__,
                sqs_message_id=message_id,
                latency_ms=round(latency_ms, 2),
                worker_id=self.worker_id,
            )
            self._publish_metrics(processed=0, errors=1, latency_ms=latency_ms)
            return False
        finally:
            hb_done.set()
            hb_thread.join(timeout=1.0)

    def poll_once(self, wait_time_seconds: int = 20) -> int:
        resp = self.sqs.receive_message(
            QueueUrl=self.queue_url,
            MaxNumberOfMessages=1,
            WaitTimeSeconds=wait_time_seconds,
            VisibilityTimeout=self.visibility_timeout,
            AttributeNames=["ApproximateReceiveCount"],
        )
        messages = resp.get("Messages", [])
        for msg in messages:
            if self.stop_event.is_set():
                break
            self.process_message(msg)
        return len(messages)

    def run_forever(self, should_stop: Optional[Callable[[], bool]] = None) -> None:
        emit_log(
            "INFO",
            "Festive order worker started",
            queue_url=self.queue_url,
            orders_table=self.orders_table_name,
            fault_mode=self.fault_mode,
            process_delay_ms=self.process_delay_ms,
            worker_id=self.worker_id,
        )
        while not self.stop_event.is_set():
            if should_stop and should_stop():
                break
            try:
                self.poll_once(wait_time_seconds=20)
            except Exception as exc:
                emit_log("ERROR", f"SQS poll error: {exc}", error_type=type(exc).__name__, worker_id=self.worker_id)
                self.stop_event.wait(timeout=2.0)

        emit_log("INFO", "Festive order worker stopped cleanly", worker_id=self.worker_id)


def main() -> int:
    queue_url = os.getenv("ORDER_QUEUE_URL") or os.getenv("AWS_SQS_QUEUE_URL", "")
    table_name = os.getenv("ORDERS_TABLE_NAME") or os.getenv("AWS_ORDERS_TABLE", "strandops-orders")
    if not queue_url:
        emit_log("FATAL", "ORDER_QUEUE_URL is required")
        return 1

    worker = OrderWorker(queue_url=queue_url, orders_table_name=table_name)

    def _handle_signal(signum: int, _frame: Any) -> None:
        emit_log("INFO", f"Received signal {signum}; draining current message", worker_id=worker.worker_id)
        worker.stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    worker.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
