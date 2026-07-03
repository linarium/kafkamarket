from flask import Flask, request

app = Flask(__name__)


@app.route("/alerts", methods=["POST"])
def alerts():
    """Принимает POST от Alertmanager и логирует оповещения."""
    data = request.get_json(silent=True) or {}
    status = data.get("status", "unknown")
    status_ru = {"firing": "СРАБАТЫВАНИЕ", "resolved": "СНЯТ"}.get(status, status.upper())
    for alert in data.get("alerts", []):
        labels = alert.get("labels", {})
        annotations = alert.get("annotations", {})
        print(f"[АЛЕРТ {status_ru}] {labels.get('alertname')}: "
              f"{annotations.get('summary', '')} - {annotations.get('description', '')}")
    return "", 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001)
