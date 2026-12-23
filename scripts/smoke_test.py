"""Проверка API, Kafka, планировщика и разграничения доступа.
Запуск после docker compose up --build -d: python scripts/smoke_test.py
"""
import datetime as dt
import json
import time
import urllib.error
import urllib.request
import uuid

USERS, DEADLINES, REMINDERS = [f"http://localhost:{p}/api" for p in (8081, 8082, 8083)]


def call(method, url, data=None, token=None, expected=200):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(
        url, json.dumps(data).encode() if data is not None else None, headers, method=method
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            assert response.status == expected, response.status
            return json.load(response)
    except urllib.error.HTTPError as error:
        assert error.code == expected, (url, error.code, error.read().decode())


def register():
    email = f"test-{uuid.uuid4().hex[:12]}@example.org"
    password = "DeadlineTest123"
    call("POST", USERS + "/users/register", {"name": "Student", "email": email, "password": password})
    return call("POST", USERS + "/users/login", {"email": email, "password": password})["token"]


def future(minutes):
    return (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=minutes)).isoformat(timespec="seconds")


def wait_status(token, deadline_id, state):
    for _ in range(40):
        result = call("GET", REMINDERS + "/reminders", token=token)
        for reminder in result["reminders"]:
            if reminder["deadline_id"] == deadline_id and reminder["status"] == state:
                return reminder
        time.sleep(1)
    raise AssertionError(f"Reminder {deadline_id} did not reach {state}")


def main():
    token, other = register(), register()
    call("GET", USERS + "/users/me", token=token)
    call("GET", DEADLINES + "/deadlines", expected=401)

    # Время напоминания уже наступило, а срок задачи ещё впереди.
    task = call("POST", DEADLINES + "/deadlines", {
        "title": "Сдать лабораторную", "description": "Подготовить отчёт",
        "due_at": future(4), "remind_before_minutes": 5
    }, token)
    task_url = DEADLINES + "/deadlines/" + task["id"]
    call("GET", task_url, token=token)
    call("GET", task_url, token=token)  # cache hit
    call("GET", task_url, token=other, expected=404)
    assert any(d["id"] == task["id"] for d in call("GET", DEADLINES + "/deadlines", token=token)["deadlines"])
    reminder = wait_status(token, task["id"], "sent")
    assert not reminder["read"]
    read = call("PATCH", REMINDERS + "/reminders/" + reminder["id"] + "/read", {}, token)
    assert read["read"]
    assert not call("GET", REMINDERS + "/reminders", token=other)["reminders"]
    print("OK: Kafka, отправка и чтение напоминания, изоляция пользователей")

    task = call("POST", DEADLINES + "/deadlines", {
        "title": "Контрольная", "due_at": future(60), "remind_before_minutes": 5
    }, token)
    task_url = DEADLINES + "/deadlines/" + task["id"]
    wait_status(token, task["id"], "pending")
    call("GET", task_url, token=token)  # cache before update
    updated = call("PUT", task_url, {
        "title": "Перенесённая контрольная", "due_at": future(120), "remind_before_minutes": 10
    }, token)
    assert call("GET", task_url, token=token)["title"] == updated["title"]
    for _ in range(40):
        reminder = wait_status(token, task["id"], "pending")
        if reminder["title"] == updated["title"]:
            break
        time.sleep(1)
    else:
        raise AssertionError("Reminder was not updated")
    assert call("PATCH", task_url + "/complete", {}, token)["completed"]
    wait_status(token, task["id"], "cancelled")
    call("DELETE", task_url, token=token)
    call("GET", task_url, token=token, expected=404)
    print("OK: перенос дедлайна, завершение, удаление и отмена напоминания")


if __name__ == "__main__":
    main()
