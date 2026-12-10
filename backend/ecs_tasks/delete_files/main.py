import argparse
import json
import os
import sys
import signal
import time
import logging
from multiprocessing import cpu_count, get_context
from operator import itemgetter

import boto3
import pyarrow as pa
from boto_utils import get_session, json_lines_iterator, parse_s3_url
from botocore.config import Config
from botocore.exceptions import ClientError
from pyarrow.lib import ArrowException
from tenacity import (
    retry,
    retry_if_exception,
    wait_random_exponential,
    stop_after_attempt,
    stop_after_delay,
    before_sleep_log,
)

from cse import decrypt, encrypt, is_kms_cse_encrypted
from events import (
    sanitize_message,
    emit_failure_event,
    emit_deletion_event,
    emit_skipped_event,
)
from json_handler import delete_matches_from_json_file
from parquet_handler import delete_matches_from_parquet_file
from s3 import (
    delete_old_versions,
    DeleteOldVersionsError,
    fetch_manifest,
    get_object_info,
    IntegrityCheckFailedError,
    rollback_object_version,
    save,
    validate_bucket_versioning,
    verify_object_versions_integrity,
)

FIVE_MB = 5 * 2**20
ROLE_SESSION_NAME = "s3f2"

# Retry attempts for the AWS SDK clients (boto3 + pyarrow). "adaptive" mode adds
# client-side rate limiting that backs off the request rate when S3 signals
# throttling (SlowDown / 503). These handle the fine-grained, per-request retries.
SDK_MAX_ATTEMPTS = int(os.getenv("S3_SDK_MAX_ATTEMPTS", 10))
BOTO_RETRY_CONFIG = Config(
    retries={"max_attempts": SDK_MAX_ATTEMPTS, "mode": "adaptive"}
)

# Outer application-level retry around the whole read block. Kept SMALL and
# independent of the SDK attempts to avoid multiplicative amplification
# (SDK ~10x per attempt * a large outer count = ~100 underlying attempts). The
# SDK does fine-grained retries; this just re-runs the block for failures the
# SDK can't recover from (e.g. a mid-stream IncompleteRead, which botocore does
# not retry once the API call has "succeeded" and the body is being consumed).
READ_MAX_ATTEMPTS = int(os.getenv("S3_READ_MAX_ATTEMPTS", 4))
# Hard wall-clock bound for the outer retry. Must stay comfortably under the
# DelObjQ SQS VisibilityTimeout so a message is never re-delivered to a second
# worker while this one is still retrying.
READ_MAX_RETRY_SECONDS = int(os.getenv("S3_READ_MAX_RETRY_SECONDS", 300))

# The read/download of the source object (HeadObject / GetObject / decrypt) is
# strictly side-effect free: it runs BEFORE any new object version is written,
# so retrying it can never corrupt data or object/version integrity.
#
#RETRY BY DEFAULT, refusing to retry
# only a small, stable denylist of errors that are clearly PERMANENT . New transient network/streaming failures are then
# absorbed automatically. 5xx / 503 SlowDown /
# throttling / connection errors are retryable with exponential backoff, while
# auth (403) and not-found (404) are permanent.

# AWS S3/KMS error codes that are permanent for a read (retrying won't help).
# Includes bare numeric HTTP codes because pyarrow/botocore sometimes surface
# the HTTP status as the error Code (e.g. "404" for a HeadObject not-found).
PERMANENT_S3_ERROR_CODES = {
    "AccessDenied",
    "AllAccessDisabled",
    "InvalidAccessKeyId",
    "SignatureDoesNotMatch",
    "NoSuchBucket",
    "NoSuchKey",
    "NoSuchVersion",
    "MethodNotAllowed",
    "InvalidObjectState",
    "KMS.DisabledException",
    "KMS.AccessDeniedException",
    "AccessDeniedException",
    "400",
    "401",
    "403",
    "404",
    "405",
    "409",
}
# HTTP status codes that are permanent client errors for a read
# (auth / not-found / bad-request / conflict). 429 and 5xx are transient.
PERMANENT_S3_STATUS_CODES = {400, 401, 403, 404, 405, 409}

# AWS error codes that are RETRYABLE despite carrying a permanent-looking status
# (e.g. RequestTimeout is HTTP 400 but AWS says to retry; OperationAborted is 409
# from a concurrent conflict and is retryable). Checked before the status blanket.
RETRYABLE_S3_ERROR_CODES = {
    "RequestTimeout",
    "RequestTimeoutException",
    "OperationAborted",
    "InternalError",
    "SlowDown",
    "ServiceUnavailable",
    "ThrottlingException",
    "Throttling",
    "RequestThrottled",
    "RequestThrottledException",
}

# Local/logic exception types: a bug or unrecoverable local condition, not a
# transient S3/network issue -> never retry.
PERMANENT_EXCEPTION_TYPES = (
    KeyError,
    ValueError,
    TypeError,
    AttributeError,
    ImportError,
    NotImplementedError,
    MemoryError,  # a bigger object won't fit on retry
)

logger = logging.getLogger(__name__)
logger.setLevel(os.getenv("LOG_LEVEL", logging.INFO))
formatter = logging.Formatter("[%(levelname)s] PID:%(process)d> %(message)s")
handler = logging.StreamHandler(stream=sys.stdout)
handler.setFormatter(formatter)
logger.addHandler(handler)


def is_permanent_read_error(exception):
    """
    True only for errors that are clearly PERMANENT for a read (retrying will
    never succeed): auth, not-found, bad-request, corrupt data, or a local bug.
    Everything else is treated as transient. Classified by STABLE, structured
    signals (exception type, AWS error code, HTTP status)
    """
    # Corrupt/unreadable parquet is a permanent data problem.
    if isinstance(exception, ArrowException):
        return True

    # Local/logic errors are bugs, not transient S3 conditions.
    if isinstance(exception, PERMANENT_EXCEPTION_TYPES):
        return True

    # botocore ClientError carries a structured AWS error code + HTTP status.
    if isinstance(exception, ClientError):
        code = exception.response.get("Error", {}).get("Code", "")
        status = exception.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        # Retryable codes win even when the status looks permanent, e.g.
        # RequestTimeout is HTTP 400 but AWS documents it as retryable.
        if code in RETRYABLE_S3_ERROR_CODES:
            return False
        if code in PERMANENT_S3_ERROR_CODES:
            return True
        if status in PERMANENT_S3_STATUS_CODES:
            return True
        # 429 / 5xx / throttling ClientErrors are transient -> retry.
        return False

    # pyarrow surfaces S3 errors as OSError with the AWS code only in the
    # message (no structured fields). Treat auth/not-found as permanent;
    # everything else (SLOW_DOWN, 503, checksum mismatch, connection drops, ...)
    # is transient.
    message = str(exception).lower()
    permanent_markers = (
        "access denied",
        "access_denied",
        "accessdenied",
        "forbidden",
        "http status 400",
        "http status 401",
        "http status 403",
        "http status 404",
        "no such key",
        "no_such_key",
        "nosuchkey",
        "no such bucket",
        "nosuchbucket",
    )
    return any(marker in message for marker in permanent_markers)


def is_retryable_read_error(exception):
    """
    Retry-unless-permanent policy for the side-effect-free read block: retry any
    error that is not on the permanent denylist. FileNotFoundError is excluded so
    the existing ignore-not-found handling in execute() still applies.
    """
    if isinstance(exception, FileNotFoundError):
        return False
    return not is_permanent_read_error(exception)


def handle_error(
    sqs_msg,
    message_body,
    err_message,
    event_name="ObjectUpdateFailed",
    change_msg_visibility=True,
):
    logger.error(sanitize_message(err_message, message_body))
    try:
        emit_failure_event(message_body, err_message, event_name)
    except KeyError:
        logger.error("Unable to emit failure event due to invalid Job ID")
    except (json.decoder.JSONDecodeError, ValueError):
        logger.error("Unable to emit failure event due to invalid message")
    except ClientError as e:
        logger.error("Unable to emit failure event: %s", str(e))

    if change_msg_visibility:
        try:
            sqs_msg.change_visibility(VisibilityTimeout=0)
        except (
            sqs_msg.meta.client.exceptions.MessageNotInflight,
            sqs_msg.meta.client.exceptions.ReceiptHandleIsInvalid,
        ) as e:
            logger.error("Unable to change message visibility: %s", str(e))


def handle_skip(sqs_msg, message_body, skip_reason):
    sqs_msg.delete()
    logger.info(sanitize_message(skip_reason, message_body))
    emit_skipped_event(message_body, skip_reason)


def validate_message(message):
    body = json.loads(message)
    mandatory_keys = ["JobId", "Object", "Columns"]
    for k in mandatory_keys:
        if k not in body:
            raise ValueError("Malformed message. Missing key: %s", k)


def delete_matches_from_file(input_file, to_delete, file_format, compressed=False):
    logger.info("Generating new file without matches")
    if file_format == "json":
        return delete_matches_from_json_file(input_file, to_delete, compressed)
    return delete_matches_from_parquet_file(input_file, to_delete)


def build_matches(cols, manifest_object):
    """
    This function takes the columns and the manifests, and returns
    the match_ids grouped by column.
    Input example:
    [{"Column":"customer_id", "Type":"Simple"}]
    Output example:
    [{"Column":"customer_id", "Type":"Simple", "MatchIds": {123, 234}}]
    """
    COMPOSITE_MATCH_TOKEN = "_S3F2COMP_"
    manifest = fetch_manifest(manifest_object)
    matches = {}
    for line in json_lines_iterator(manifest):
        if not line["QueryableColumns"] in matches:
            matches[line["QueryableColumns"]] = set()
        is_simple = len(line["Columns"]) == 1
        match = line["MatchId"][0] if is_simple else tuple(line["MatchId"])
        matches[line["QueryableColumns"]].add(match)
    return list(
        map(
            lambda c: {
                "MatchIds": matches[
                    (
                        COMPOSITE_MATCH_TOKEN.join(c["Columns"])
                        if "Columns" in c
                        else c["Column"]
                    )
                ],
                **c,
            },
            cols,
        )
    )


@retry(
    retry=retry_if_exception(is_retryable_read_error),
    # Jittered exponential backoff. Jitter is important because S3 throttles a
    # whole prefix at once, so many workers fail simultaneously; without jitter
    # they would all retry in lockstep and re-create the thundering herd.
    wait=wait_random_exponential(multiplier=1, max=30),
    # Bounded by BOTH an attempt count and a total wall-clock, whichever comes
    # first. The wall-clock cap keeps us well under the SQS visibility timeout so
    # a message is never re-delivered to a second worker mid-retry.
    stop=(
        stop_after_attempt(READ_MAX_ATTEMPTS) | stop_after_delay(READ_MAX_RETRY_SECONDS)
    ),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)
def read_and_delete_matches(
    s3,
    client,
    kms_client,
    input_bucket,
    input_key,
    object_path,
    cols,
    manifest_object,
    file_format,
):
    """
    Fetch the manifest, download the source object, and produce the redacted
    output in-memory.

    This performs only READ operations against S3 -- the manifest fetch
    (boto3 streamed read) AND the source-object read (HeadObject / GetObject via
    pyarrow) -- and finishes BEFORE any new version is written. Both reads are
    inside this retry: the manifest is a large boto3 streamed .read() whose
    mid-stream failures (IncompleteRead / connection broken) botocore does NOT
    retry on its own, so it must be covered here. The retry is scoped tightly to
    this block so it never re-runs the destructive write/version-delete steps.
    """
    # Build match ids from the manifest (large boto3 streamed read -> retryable).
    match_ids = build_matches(cols, manifest_object)
    logger.info("Downloading and opening %s object in-memory", object_path)
    with s3.open_input_stream(
        "{}/{}".format(input_bucket, input_key),
        buffer_size=FIVE_MB,
    ) as f:
        source_metadata = f.metadata()
        source_version = source_metadata["VersionId"].decode("utf-8")
        source_size = source_metadata["Content-Length"].decode("utf-8")
        logger.info(
            "Download Complete. Using object version %s as source (object size: %s)",
            source_version,
            source_size,
        )
        # Write new file in-memory
        compressed = object_path.endswith(".gz")
        object_info, _ = get_object_info(
            client, input_bucket, input_key, source_version
        )
        metadata = object_info["Metadata"]
        is_encrypted = is_kms_cse_encrypted(metadata)
        input_file = decrypt(f, metadata, kms_client) if is_encrypted else f
        out_sink, stats = delete_matches_from_file(
            input_file, match_ids, file_format, compressed
        )
    return out_sink, stats, source_version, metadata, is_encrypted


def execute(queue_url, message_body, receipt_handle):
    logger.info("Message received")
    queue = get_queue(queue_url)
    msg = queue.Message(receipt_handle)
    try:
        # Parse and validate incoming message
        validate_message(message_body)
        body = json.loads(message_body)
        session = get_session(body.get("RoleArn"), ROLE_SESSION_NAME)
        ignore_not_found_exceptions = body.get("IgnoreObjectNotFoundExceptions", False)
        client = session.client("s3", config=BOTO_RETRY_CONFIG)
        kms_client = session.client("kms", config=BOTO_RETRY_CONFIG)
        cols, object_path, job_id, file_format, manifest_object = itemgetter(
            "Columns", "Object", "JobId", "Format", "Manifest"
        )(body)
        input_bucket, input_key = parse_s3_url(object_path)
        validate_bucket_versioning(client, input_bucket)
        s3 = pa.fs.S3FileSystem(
            region=os.getenv("AWS_DEFAULT_REGION"),
            session_name=ROLE_SESSION_NAME,
            external_id=ROLE_SESSION_NAME,
            role_arn=body.get("RoleArn"),
            load_frequency=60 * 60,
            retry_strategy=pa.fs.AwsStandardS3RetryStrategy(
                max_attempts=SDK_MAX_ATTEMPTS
            ),
        )
        # Fetch the manifest, download the object, and redact in-memory. All
        # reads are retried (with jittered backoff) before any write occurs; see
        # read_and_delete_matches.
        out_sink, stats, source_version, metadata, is_encrypted = (
            read_and_delete_matches(
                s3,
                client,
                kms_client,
                input_bucket,
                input_key,
                object_path,
                cols,
                manifest_object,
                file_format,
            )
        )
        if stats["DeletedRows"] == 0:
            raise ValueError(
                "The object {} was processed successfully but no rows required deletion".format(
                    object_path
                )
            )
        with pa.BufferReader(out_sink.getvalue()) as output_buf:
            if is_encrypted:
                output_buf, metadata = encrypt(output_buf, metadata, kms_client)
            logger.info("Uploading new object version to S3")
            new_version = save(
                client,
                output_buf,
                input_bucket,
                input_key,
                metadata,
                source_version,
            )
        logger.info("New object version: %s", new_version)
        verify_object_versions_integrity(
            client, input_bucket, input_key, source_version, new_version
        )
        if body.get("DeleteOldVersions"):
            logger.info(
                "Deleting object {} versions older than version {}".format(
                    input_key, new_version
                )
            )
            delete_old_versions(client, input_bucket, input_key, new_version)
        msg.delete()
        emit_deletion_event(body, stats)
    except FileNotFoundError as e:
        err_message = "Apache Arrow S3FileSystem Error: {}".format(str(e))
        if ignore_not_found_exceptions:
            handle_skip(msg, body, "Ignored error: {}".format(err_message))
        else:
            handle_error(msg, message_body, err_message)
    except (KeyError, ArrowException) as e:
        err_message = "Apache Arrow processing error: {}".format(str(e))
        handle_error(msg, message_body, err_message)
    except IOError as e:
        err_message = "Unable to retrieve object: {}".format(str(e))
        handle_error(msg, message_body, err_message)
    except MemoryError as e:
        err_message = "Insufficient memory to work on object: {}".format(str(e))
        handle_error(msg, message_body, err_message)
    except ClientError as e:
        ignore_error = False
        err_message = "ClientError: {}".format(str(e))
        if e.operation_name == "PutObjectAcl":
            err_message += ". Redacted object uploaded successfully but unable to restore WRITE ACL"
        if e.operation_name == "ListObjectVersions":
            err_message += ". Could not verify redacted object version integrity"
        if e.operation_name == "HeadObject" and e.response["Error"]["Code"] == "404":
            ignore_error = ignore_not_found_exceptions
        if ignore_error:
            skip_reason = "Ignored error: {}".format(err_message)
            handle_skip(msg, body, skip_reason)
        else:
            handle_error(msg, message_body, err_message)
    except ValueError as e:
        err_message = "Unprocessable message: {}".format(str(e))
        handle_error(msg, message_body, err_message)
    except DeleteOldVersionsError as e:
        err_message = "Unable to delete previous versions: {}".format(str(e))
        handle_error(msg, message_body, err_message)
    except IntegrityCheckFailedError as e:
        err_description, client, bucket, key, version_id = e.args
        err_message = "Object version integrity check failed: {}".format(
            err_description
        )
        handle_error(msg, message_body, err_message)
        rollback_object_version(
            client,
            bucket,
            key,
            version_id,
            on_error=lambda err: handle_error(
                None, "{}", err, "ObjectRollbackFailed", False
            ),
        )
    except Exception as e:
        err_message = "Unknown error during message processing: {}".format(str(e))
        handle_error(msg, message_body, err_message)


def kill_handler(msgs, process_pool):
    logger.info("Received shutdown signal. Cleaning up %s messages", str(len(msgs)))
    process_pool.terminate()
    for msg in msgs:
        try:
            handle_error(msg, msg.body, "SIGINT/SIGTERM received during processing")
        except (ClientError, ValueError) as e:
            logger.error("Unable to gracefully cleanup message: %s", str(e))
    sys.exit(1 if len(msgs) > 0 else 0)


def get_queue(queue_url, **resource_kwargs):
    if not resource_kwargs.get("endpoint_url") and os.getenv("AWS_DEFAULT_REGION"):
        resource_kwargs["endpoint_url"] = "https://sqs.{}.{}".format(
            os.getenv("AWS_DEFAULT_REGION"), os.getenv("AWS_URL_SUFFIX")
        )
    sqs = boto3.resource("sqs", **resource_kwargs)
    return sqs.Queue(queue_url)


def main(queue_url, max_messages, wait_time, sleep_time):
    logger.info("CPU count for system: %s", cpu_count())
    messages = []
    queue = get_queue(queue_url)
    with get_context("spawn").Pool(maxtasksperchild=1) as pool:
        signal.signal(signal.SIGINT, lambda *_: kill_handler(messages, pool))
        signal.signal(signal.SIGTERM, lambda *_: kill_handler(messages, pool))
        while 1:
            logger.info("Fetching messages...")
            messages = queue.receive_messages(
                WaitTimeSeconds=wait_time, MaxNumberOfMessages=max_messages
            )
            if len(messages) == 0:
                logger.info("No messages. Sleeping")
                time.sleep(sleep_time)
            else:
                processes = [(queue_url, m.body, m.receipt_handle) for m in messages]
                pool.starmap(execute, processes)
                messages = []


def parse_args(args):
    parser = argparse.ArgumentParser(
        description="Read and process new deletion tasks from a deletion queue"
    )
    parser.add_argument("--wait_time", type=int, default=5)
    parser.add_argument("--max_messages", type=int, default=1)
    parser.add_argument("--sleep_time", type=int, default=30)
    parser.add_argument(
        "--queue_url", type=str, default=os.getenv("DELETE_OBJECTS_QUEUE")
    )
    return parser.parse_args(args)


if __name__ == "__main__":
    opts = parse_args(sys.argv[1:])
    main(opts.queue_url, opts.max_messages, opts.wait_time, opts.sleep_time)
