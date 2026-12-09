import asyncio
import concurrent.futures
import logging
import queue
import sys
import threading
from collections.abc import Awaitable, Callable, Iterable, MutableMapping
from http import HTTPStatus
from typing import Any

logging.basicConfig(stream=sys.stderr)
asgi2wsgi_logger = logging.getLogger(__name__)
asgi2wsgi_logger.setLevel(logging.DEBUG)

# Thread-local storage for managing asyncio event loops.
# Each worker thread processing an ASGI application request maintains its own independent event loop.
_thread_local = threading.local()

# Default encoding for HTTP headers, as specified by RFCs (typically Latin-1).
ENCODING = "latin-1"
# Maximum size of the request body to be read into memory (10 MB).
# This limit prevents excessive memory consumption from very large uploads,
# especially when the underlying WSGI server might buffer the entire body.
MAX_BODY_SIZE = 10 * 1024 * 1024

type StartResponse = Callable[[str, list[tuple[str, str]]], None]
type WSGIEnviron = dict[str, Any]
type StartQueue = queue.SimpleQueue[tuple[str, list[tuple[str, str]]]]
type ChunkQueue = queue.SimpleQueue[bytes | None]
type Scope = MutableMapping[str, Any]
type Message = MutableMapping[str, Any]
type Send = Callable[[Message], Awaitable[None]]
type Receive = Callable[[], Awaitable[Message]]
type ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]
type ASGIHeaders = list[tuple[str, str]]


class ASGI2WSGI:
    def __init__(
        self,
        app: ASGIApp,
        num_workers: int = 1,
        log_format: str = "%(asctime)s - %(levelname)s - %(name)s - %(message)s",
        log_stream: Any = sys.stderr,
        logger: logging.Logger = asgi2wsgi_logger,
    ) -> None:

        self._app = app
        # Initialize ThreadPoolExecutor. This executor will typically persist for the
        # lifetime of the application process, handling multiple concurrent WSGI requests.
        self._executor = concurrent.futures.ThreadPoolExecutor(max_workers=num_workers)

        # configure logging related stuffs
        handler = logging.StreamHandler(log_stream)
        formatter = logging.Formatter(log_format)
        handler.setFormatter(formatter)
        self._logger = logger
        self._logger.addHandler(handler)
        self._logger.propagate = False  # Prevent messages from being passed to ancestor loggers (e.g., the root logger)
        self._logger.debug("Logger format set to: %s", log_format)
        self._logger.debug("Logger stream set to: %s", log_stream)
        self._logger.info(
            "ASGI2WSGI adapter initialized with %d worker threads.", num_workers
        )

    def __call__(
        self,
        environ: WSGIEnviron,
        start_response: StartResponse,
    ) -> Iterable[bytes]:
        request_headers: list[tuple[bytes, bytes]] = []

        self._logger.debug(
            "Received WSGI request for path: %s", environ.get("PATH_INFO", "/")
        )

        # Extract HTTP headers from the WSGI environment.
        for key, value in environ.items():
            if key.startswith("HTTP_"):
                # Convert 'HTTP_ACCEPT_ENCODING' to 'accept-encoding' byte string.
                header_name = key[5:].replace("_", "-").lower().encode(ENCODING)
                request_headers.append((header_name, value.encode(ENCODING)))
                self._logger.debug(
                    "Parsed header: %s: %s", header_name.decode(ENCODING), value
                )

        # Add standard content headers (e.g., Content-Type, Content-Length) if present.
        for header_name_key in ("CONTENT_TYPE", "CONTENT_LENGTH"):
            if value := environ.get(header_name_key):
                header_name = header_name_key.replace("_", "-").lower().encode(ENCODING)
                request_headers.append((header_name, value.encode(ENCODING)))
                self._logger.debug(
                    "Parsed content header: %s: %s",
                    header_name.decode(ENCODING),
                    value,
                )

        # Construct the ASGI scope dictionary from the WSGI environment.
        server_port: int = int(environ.get("SERVER_PORT", "80"))
        remote_port: int = int(environ.get("REMOTE_PORT", "0"))

        server_protocol: str = environ.get("SERVER_PROTOCOL", "HTTP/1.1")
        http_version: str = (
            server_protocol.split("/")[1] if "/" in server_protocol else "1.1"
        )

        scope: Scope = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.1"},
            "http_version": http_version,
            "method": environ["REQUEST_METHOD"],
            "headers": request_headers,
            "path": environ.get("PATH_INFO", "/"),
            "root_path": environ.get("SCRIPT_NAME", ""),
            "raw_path": environ.get("PATH_INFO", "/").encode(ENCODING),
            "query_string": environ.get("QUERY_STRING", "").encode(ENCODING),
            "server": (environ.get("SERVER_NAME", "localhost"), server_port),
            "client": (environ.get("REMOTE_ADDR", "127.0.0.1"), remote_port),
            "scheme": environ.get("wsgi.url_scheme", "http"),
            "extensions": {},
        }
        self._logger.debug(
            "Constructed ASGI scope: %s",
            {
                k: v
                for k, v in scope.items()
                if k not in ["headers", "body", "raw_path"]
            },
        )

        # Read the request body. WSGI servers typically provide it via wsgi.input.
        request_body: bytes = b""
        if content_length_str := environ.get("CONTENT_LENGTH"):
            try:
                length: int = min(int(content_length_str), MAX_BODY_SIZE)
                request_body = environ["wsgi.input"].read(length)
                self._logger.debug(
                    "Read %d bytes from request body.", len(request_body)
                )
            except (ValueError, TypeError):
                # Log if CONTENT_LENGTH is invalid or input stream issues occur. Proceed with an empty body.
                self._logger.exception(
                    "Failed to read request body for %s (CONTENT_LENGTH: %s) due to invalid length or stream error:",
                    scope["path"],
                    content_length_str,
                )
            except Exception:
                # Catch any other unexpected errors during input reading.
                self._logger.exception(
                    "Unexpected error reading wsgi.input for %s:",
                    scope["path"],
                )
        else:
            self._logger.debug("No CONTENT_LENGTH header, assuming empty request body.")

        start_queue: StartQueue = queue.SimpleQueue()
        chunk_queue: ChunkQueue = queue.SimpleQueue()

        # Submit the ASGI application execution to the thread pool.
        # The `_run_asgi_in_thread` method encapsulates the ASGI application's lifecycle.
        future: concurrent.futures.Future[None] = self._executor.submit(
            self._run_asgi_in_thread,
            scope,
            request_body,
            start_queue,
            chunk_queue,
        )
        self._logger.debug(
            "ASGI application submitted to thread pool for %s", scope["path"]
        )

        try:
            # Wait for the ASGI application to complete its execution or raise an exception.
            future.result()
            self._logger.debug(
                "ASGI thread for %s completed successfully or handled its exception.",
                scope["path"],
            )
        except asyncio.CancelledError:
            self._logger.error(
                "ASGI thread for %s was cancelled. This may indicate a timeout or shutdown.",
                scope["path"],
            )
        except TimeoutError:
            self._logger.error(
                "ASGI thread for %s timed out. The request may have taken too long to process.",
                scope["path"],
            )
        except Exception:
            self._logger.exception(
                "Exception propagated from ASGI thread for %s, handled by error response mechanism:",
                scope["path"],
            )

        wsgi_headers: list[tuple[str, str]]
        status, wsgi_headers = start_queue.get()
        self._logger.debug(
            "Received HTTP status '%s' and headers from ASGI thread.", status
        )

        def response_stream() -> Iterable[bytes]:
            while True:
                chunk: bytes | None = chunk_queue.get()
                if chunk is None:
                    self._logger.debug(
                        "Received end-of-stream sentinel for %s.", scope["path"]
                    )
                    break
                self._logger.debug(
                    "Yielding %d bytes of response body for %s.",
                    len(chunk),
                    scope["path"],
                )
                yield chunk

        start_response(status, wsgi_headers)
        self._logger.debug(
            "Called start_response for %s with status '%s'.",
            scope["path"],
            status,
        )

        return response_stream()

    def _run_asgi_in_thread(
        self,
        scope: Scope,
        request_body: bytes,
        start_queue: StartQueue,
        chunk_queue: ChunkQueue,
    ) -> None:

        if not hasattr(_thread_local, "loop") or _thread_local.loop.is_closed():
            _thread_local.loop = asyncio.new_event_loop()
            self._logger.debug(
                "Created new asyncio event loop for thread %s.",
                threading.get_ident(),
            )
        else:
            self._logger.debug(
                "Reusing existing asyncio event loop for thread %s.",
                threading.get_ident(),
            )

        _loop = _thread_local.loop
        asyncio.set_event_loop(_loop)
        self._logger.debug("ASGI thread started for %s", scope["path"])

        async def send(message: Message) -> None:
            message_type: Any = message.get("type")
            self._logger.debug(
                "ASGI send message of type '%s' for %s.",
                message_type,
                scope["path"],
            )

            if message_type == "http.response.start":
                # Extract status code and headers from the ASGI 'start' message.
                status_code: int = message.get("status", 200)
                status: str = f"{status_code} {HTTPStatus(status_code).phrase}"

                # Decode headers from bytes to strings for WSGI compliance.
                wsgi_headers: ASGIHeaders = []
                for k_bytes, v_bytes in message.get("headers", []):
                    try:
                        wsgi_headers.append(
                            (k_bytes.decode(ENCODING), v_bytes.decode(ENCODING))
                        )
                    except UnicodeDecodeError:
                        self._logger.warning(
                            "Failed to decode header %r: %r using %s encoding. Skipping or using fallback.",
                            k_bytes,
                            v_bytes,
                            ENCODING,
                        )
                        # Fallback to ignore errors if decoding fails to avoid crashing
                        wsgi_headers.append(
                            (
                                k_bytes.decode(ENCODING, errors="ignore"),
                                v_bytes.decode(ENCODING, errors="ignore"),
                            )
                        )

                start_queue.put((status, wsgi_headers))
                self._logger.debug(
                    "Queued HTTP response start for %s: status=%s, headers=%s",
                    scope["path"],
                    status,
                    wsgi_headers,
                )
            elif message_type == "http.response.body":
                # Queue body chunks. If 'body' is missing, default to empty bytes.
                body_chunk: bytes = message.get("body", b"")
                chunk_queue.put(body_chunk)
                self._logger.debug(
                    "Queued %d bytes of response body for %s (more_body: %s).",
                    len(body_chunk),
                    scope["path"],
                    message.get("more_body", False),
                )

                # If 'more_body' is explicitly False (or absent, defaulting to False),
                # it signals the end of the response body stream.
                if not message.get("more_body", False):
                    chunk_queue.put(None)
                    self._logger.debug(
                        "Queued end-of-stream sentinel for %s.", scope["path"]
                    )
            else:
                self._logger.warning(
                    "Received unhandled ASGI message type '%s' for %s.",
                    message_type,
                    scope["path"],
                )

        async def receive() -> Message:
            self._logger.debug(
                "ASGI receive called for %s, providing request body (%d bytes).",
                scope["path"],
                len(request_body),
            )
            return {
                "type": "http.request",
                "body": request_body,
                "more_body": False,
            }

        try:
            # Run the ASGI application's main coroutine to completion within this thread's event loop.
            self._logger.debug("Running ASGI application for %s.", scope["path"])
            _loop.run_until_complete(self._app(scope, receive, send))
            self._logger.debug("ASGI application finished for %s.", scope["path"])
        except Exception:
            self._logger.exception(
                "Exception caught in ASGI application thread for %s:",
                scope["path"],
            )
            if start_queue.empty():
                # Only send a 500 error if the `http.response.start` message hasn't been processed yet.
                # If headers were already sent, the WSGI server cannot change the status code.
                self._logger.error(
                    "ASGI application failed for %s before headers were sent. Sending 500 Internal Server Error.",
                    scope["path"],
                )
                start_queue.put(
                    (
                        "500 Internal Server Error",
                        [("Content-Type", "text/plain")],
                    )
                )
                chunk_queue.put(
                    b"Internal Server Error: An unexpected error occurred in the ASGI application."
                )
            else:
                self._logger.warning(
                    "ASGI application for %s failed after headers were sent. Cannot send 500 status.",
                    scope["path"],
                )
            chunk_queue.put(None)
            # Re-raise the exception to be propagated back to the main WSGI thread
            # via `future.result()` in the `__call__` method.
            raise
        finally:
            # Attempt to shut down async generators for resource cleanup.
            try:
                _loop.run_until_complete(_loop.shutdown_asyncgens())
                self._logger.debug(
                    "Async generators shut down successfully for thread %s (request %s).",
                    threading.get_ident(),
                    scope["path"],
                )
            except Exception:
                # Log exceptions during shutdown_asyncgens as debug info,
                # as they are often non-critical or due to the loop being in a certain state.
                self._logger.exception(
                    "Exception during asyncio loop shutdown_asyncgens for thread %s (request %s):",
                    threading.get_ident(),
                    scope["path"],
                )
            finally:
                _loop.close()
                self._logger.debug(
                    "Asyncio event loop closed for thread %s (request %s).",
                    threading.get_ident(),
                    scope["path"],
                )
