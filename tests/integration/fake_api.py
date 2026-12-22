"""
Fake Agor API that runs in a background thread.

1. serve() sets the files of the current run.
2. GET /package_show returns the resources list.
3. GET /files/<file_id>/<file_name> returns the content or the error status.
4. Every download request is counted per file id in `downloads`.
"""

import json
import threading
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fake_files import FakeResource


class FakeAPI:
    """Small HTTP server on a free local port."""

    def __init__(self) -> None:
        """Create the server. It does not answer until start() is called."""
        self.resources: dict[str, FakeResource] = {}
        self.downloads: Counter[str] = Counter()
        self._lock = threading.Lock()
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), self._handler())
        self.base_url = f"http://127.0.0.1:{self._server.server_port}"
        self.list_url = f"{self.base_url}/package_show"

    def start(self) -> None:
        """Answer requests in a background thread."""
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def stop(self) -> None:
        """Stop the server and free the port."""
        self._server.shutdown()
        self._server.server_close()

    def serve(self, resources: list[FakeResource]) -> None:
        """Set the files of a new run and forget the old download counts."""
        self.resources = {resource.file_id: resource for resource in resources}
        self.downloads = Counter()

    def _resource_list(self) -> dict:
        """Build the JSON answer of the list endpoint."""
        resources = [
            {
                "id": r.file_id,
                "url": f"{self.base_url}/files/{r.file_id}/{r.file_name}",
                "description": f"Fake file {r.file_name}",
                "size": len(r.content),
                "last_modified": r.last_modified,
            }
            for r in self.resources.values()
        ]
        return {"result": {"resources": resources}}

    def _handler(self) -> type[BaseHTTPRequestHandler]:
        """Build the request handler class that reads from this FakeAPI."""
        api = self

        class Handler(BaseHTTPRequestHandler):
            """Answer the list and download requests."""

            def do_GET(self) -> None:
                """Route the request to the list or to one file."""
                path = self.path.split("?")[0]
                if path == "/package_show":
                    self._reply(200, json.dumps(api._resource_list()).encode())
                    return
                file_id = path.split("/")[2]
                with api._lock:
                    api.downloads[file_id] += 1
                resource = api.resources[file_id]
                self._reply(resource.status, resource.content)

            def _reply(self, status: int, body: bytes) -> None:
                """Send the status and the body."""
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args) -> None:
                """Keep the test output clean."""

        return Handler