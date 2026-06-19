from flask import Flask, jsonify, request

from vaulkey.middleware.wsgi import WSGIIdempotencyMiddleware

flask_app = Flask(__name__)


@flask_app.post("/payments")
def create_payment():
    return jsonify({"status": "charged", "payload": request.get_json()})


app = WSGIIdempotencyMiddleware(flask_app.wsgi_app)


if __name__ == "__main__":
    from werkzeug.serving import run_simple

    run_simple("0.0.0.0", 9000, app)
