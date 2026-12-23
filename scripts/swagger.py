# Добавляет адреса сервисов и авторизацию Bearer в Swagger.
import json
from pathlib import Path

for service, port in (("users", 8081), ("deadlines", 8082), ("reminders", 8083)):
    path = Path(f"internal/pb/swagger/{service}/{service}.swagger.json")
    data = json.loads(path.read_text())
    data["host"] = f"localhost:{port}"
    data["schemes"] = ["http"]
    data["info"]["title"] = f"{service.capitalize()} API"
    data["securityDefinitions"] = {
        "Bearer": {"type": "apiKey", "name": "Authorization", "in": "header"}
    }
    for endpoint, methods in data["paths"].items():
        if endpoint not in ("/api/users/register", "/api/users/login"):
            for method in methods.values():
                method["security"] = [{"Bearer": []}]
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
