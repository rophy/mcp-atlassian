import io
import logging

import anyio
import pytest
from mcp.server.streamable_http import StreamableHTTPServerTransport
from starlette.types import Message, Scope

from mcp_atlassian.utils.logging import setup_logging


def test_setup_logging_default_level():
    """Test setup_logging with default WARNING level"""
    logger = setup_logging()

    # Check logger level is set to WARNING
    assert logger.level == logging.WARNING

    # Check root logger is configured
    root_logger = logging.getLogger()
    assert root_logger.level == logging.WARNING

    # Verify handler and formatter
    assert len(root_logger.handlers) == 1
    handler = root_logger.handlers[0]
    assert isinstance(handler, logging.Handler)
    assert handler.formatter._fmt == "%(levelname)s - %(name)s - %(message)s"


def test_setup_logging_custom_level():
    """Test setup_logging with custom DEBUG level"""
    logger = setup_logging(logging.DEBUG)

    # Check logger level is set to DEBUG
    assert logger.level == logging.DEBUG

    # Check root logger is configured
    root_logger = logging.getLogger()
    assert root_logger.level == logging.DEBUG


def test_setup_logging_removes_existing_handlers():
    """Test that setup_logging removes existing handlers"""
    # Add a test handler
    root_logger = logging.getLogger()
    test_handler = logging.StreamHandler()
    root_logger.addHandler(test_handler)
    initial_handler_count = len(root_logger.handlers)

    # Setup logging should remove existing handler
    setup_logging()

    # Verify only one handler remains
    assert len(root_logger.handlers) == 1
    assert test_handler not in root_logger.handlers


def test_setup_logging_logger_name():
    """Test that setup_logging creates logger with correct name"""
    logger = setup_logging()
    assert logger.name == "mcp-atlassian"


def test_setup_logging_logging_stream():
    """Test that setup_logging uses the correct stream"""
    stream = io.StringIO()
    logger = setup_logging(logging.DEBUG, stream)
    logger.debug("test")
    assert stream.getvalue() == f"DEBUG - {logger.name} - test\n"


@pytest.mark.parametrize(
    ("message", "exc", "is_logged"),
    [
        ("Error in standalone SSE writer", anyio.ClosedResourceError(), False),
        ("Error in standalone SSE writer", anyio.BrokenResourceError(), True),
        ("Error in standalone SSE response", anyio.ClosedResourceError(), True),
    ],
)
def test_setup_logging_filters_only_closed_sse_stream(
    message: str, exc: Exception, is_logged: bool
) -> None:
    """Only the known SSE shutdown race is suppressed."""
    stream = io.StringIO()
    setup_logging(stream=stream)

    logging.getLogger("mcp.server.streamable_http").error(message, exc_info=exc)

    assert (message in stream.getvalue()) is is_logged


def test_setup_logging_silences_sdk_session_termination_race() -> None:
    """Terminating a session as its GET stream starts logs no SDK error."""
    stream = io.StringIO()
    setup_logging(stream=stream)

    async def receive() -> Message:
        await anyio.sleep_forever()
        raise AssertionError("unreachable")

    async def send(message: Message) -> None:
        pass

    async def terminate_after(checkpoints: int) -> None:
        transport = StreamableHTTPServerTransport(mcp_session_id="abc")
        scope: Scope = {
            "type": "http",
            "method": "GET",
            "path": "/mcp",
            "query_string": b"",
            "headers": [
                (b"accept", b"text/event-stream"),
                (b"mcp-session-id", b"abc"),
            ],
        }
        async with transport.connect(), anyio.create_task_group() as tg:
            tg.start_soon(transport.handle_request, scope, receive, send)
            for _ in range(checkpoints):
                await anyio.lowlevel.checkpoint()
            await transport.terminate()
            await anyio.sleep(0.01)
            tg.cancel_scope.cancel()

    # The race depends on scheduling, so sweep the first few checkpoints
    for checkpoints in range(1, 6):
        anyio.run(terminate_after, checkpoints)

    assert "Error in standalone SSE writer" not in stream.getvalue()
