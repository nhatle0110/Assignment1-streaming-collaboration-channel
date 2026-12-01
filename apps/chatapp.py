"""
apps.chatapp
~~~~~~~~~~~~

The browser front end: a StreapRous webapp (like the framework's sampleapp) whose
routes call one user's Agent. The page itself (www/index.html, static/js,
static/css) is served by the framework as static files.

    POST /api/login         {username, password}
    POST /api/send          {target, text}             target "*" = everyone
    POST /api/logout        {}
    POST /api/events        {since}                    long poll -> {events: [...], next: n}
    POST /api/file/offer    body = the file's bytes; headers X-Target, X-Filename (URI-encoded)
    POST /api/file/respond  {file_id, accepted}

Route handlers get (headers, body) from the framework and return the JSON reply.
The framework keeps the body as text decoded with surrogateescape, so
body.encode("utf-8", "surrogateescape") gives back the exact bytes of an upload.
"""
import json
from urllib.parse import unquote

from daemon import StreapRous


def _json(body):
    try:
        return json.loads(body)
    except ValueError:
        return {}


def _reply(obj):
    return json.dumps(obj, ensure_ascii=False).encode("utf-8")


def build_app(agent):
    app = StreapRous()

    @app.route("/api/login", methods=["POST"])
    def login(headers, body):
        data = _json(body)
        return _reply(agent.login(str(data.get("username", "")), str(data.get("password", ""))))

    @app.route("/api/send", methods=["POST"])
    def send(headers, body):
        data = _json(body)
        return _reply(agent.send_text(str(data.get("target", "")), str(data.get("text", ""))))

    @app.route("/api/logout", methods=["POST"])
    def logout(headers, body):
        return _reply(agent.logout())

    @app.route("/api/events", methods=["POST"])
    def events(headers, body):
        events, next_index = agent.poll_events(int(_json(body).get("since", 0)))
        return _reply({"events": events, "next": next_index})

    @app.route("/api/file/offer", methods=["POST"])
    def file_offer(headers, body):
        return _reply(agent.offer_file(unquote(headers.get("x-target", "")),
                                       unquote(headers.get("x-filename", "")),
                                       body.encode("utf-8", "surrogateescape")))

    @app.route("/api/file/respond", methods=["POST"])
    def file_respond(headers, body):
        data = _json(body)
        return _reply(agent.respond_file(str(data.get("file_id", "")), data.get("accepted") is True))

    return app


def create_chatapp(ip, port, agent):
    """Serve the UI and the /api routes on the StreapRous raw-socket backend."""
    app = build_app(agent)
    app.prepare_address(ip, port)
    app.run()
