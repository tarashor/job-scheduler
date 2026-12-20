import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import urlopen


project_dir = Path(__file__).parent
projects = json.loads((project_dir / "projects.json").read_text())
page = (project_dir / "index.html").read_bytes()


def project_status(project):
    try:
        with urlopen(project["health"], timeout=2):
            pass
    except OSError:
        return "offline"

    if "workers" in project:
        try:
            with urlopen(project["workers"], timeout=2) as response:
                workers = json.load(response)
            if not any(worker.get("status") == "HEALTHY" for worker in workers):
                return "degraded"
        except (OSError, ValueError):
            return "degraded"
    return "running"


def last_deployment(project_id):
    receipt = Path("/deployments") / f"{project_id}.json"
    try:
        return json.loads(receipt.read_text())
    except (OSError, ValueError):
        return None


class PortalHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            self.respond("text/html; charset=utf-8", page)
        elif self.path == "/api/projects":
            statuses = [
                {
                    "id": project["id"],
                    "name": project["name"],
                    "status": project_status(project),
                    "dashboard": project["dashboard"],
                    "builds": project["builds"],
                    "deployment": last_deployment(project["id"]),
                }
                for project in projects
            ]
            self.respond("application/json", json.dumps(statuses).encode())
        else:
            self.send_error(404)

    def respond(self, content_type, body):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_request(self, code="-", size="-"):
        if code != 200:
            super().log_request(code, size)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), PortalHandler).serve_forever()
