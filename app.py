"""KubeFederator: local console for real Kubernetes contexts."""
from __future__ import annotations

import json
import hashlib
import hmac
import errno
import math
import os
import re
import secrets
import sqlite3
import threading
import webbrowser
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from provider import CommandFailure, KubernetesProvider, KindProvider
from store import Store
from demo_data import DEMO_CLUSTERS, DEMO_OPERATIONS, DEMO_NODES, DEMO_WORKLOADS, DEMO_EVENTS, DEMO_LOGS, DEMO_FEDERATED_APPS, build_demo_summary
from federation import build_resources as build_federated_resources, select_and_place, validate_labels

ROOT = Path(__file__).parent
WEB = ROOT / "web"
PORT = int(os.environ.get("KF_PORT", "8001"))
STORE = Store(ROOT / "data" / "federation.sqlite3")
KUBE = KubernetesProvider()
KIND = KindProvider()
JOBS = ThreadPoolExecutor(max_workers=4, thread_name_prefix="kf-operation")
ALLOW_PRODUCTION_MUTATIONS = os.environ.get("KF_ALLOW_PRODUCTION_MUTATIONS", "").strip().lower() in {"1", "true", "yes"}
DNS_NAME = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,38}[a-z0-9])?$")
K8S_NAME = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
IMAGE_NAME = re.compile(r"^[a-zA-Z0-9._:/@+-]{1,253}$")
ENVIRONMENTS = {"production", "staging", "development"}
REGISTRY = {}
REGISTRY_LOCK = threading.Lock()
FUTURES = {}
FUTURES_LOCK = threading.Lock()
SESSION_COOKIE = "kf_session"
SESSION_TTL_SECONDS = 8 * 60 * 60
SESSION_LOCK = threading.Lock()
SESSIONS = {}
LOGIN_FAILURES = {}


def configured_password(env_name):
    value = os.environ.get(env_name, "").strip()
    if value and len(value) < 12:
        raise RuntimeError(f"{env_name} должен содержать не менее 12 символов")
    return value


ADMIN_PASSWORD = configured_password("KF_ADMIN_PASSWORD") or "KubeAdmin2026!"
VIEWER_PASSWORD = configured_password("KF_VIEWER_PASSWORD") or "KubeView2026!"
PASSWORDS = {
    "admin": {"name": "Администратор", "role": "admin", "password": ADMIN_PASSWORD},
    "observer": {"name": "Наблюдатель", "role": "viewer", "password": VIEWER_PASSWORD},
}


class IdempotencyConflict(ValueError):
    pass


def iso_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def demo_mode_requested(request_target):
    """Treat demo mode consistently even when the query has other parameters."""
    query = parse_qs(urlparse(request_target).query, keep_blank_values=True)
    return "demo" in query.get("mode", [])


def operation_task(operation_id, work, on_success=None, on_failure=None):
    """Run a potentially long cluster operation and persist its result."""
    def run():
        STORE.update_operation(operation_id, "running", "Операция выполняется")
        try:
            result = work()
            if on_success:
                on_success(result)
            STORE.update_operation(operation_id, "succeeded", str(result or "Операция завершена"))
        except Exception as exc:
            if on_failure:
                try: on_failure(exc)
                except Exception: pass
            STORE.update_operation(operation_id, "failed", str(exc)[:3000])
    future=JOBS.submit(run)
    with FUTURES_LOCK:
        FUTURES[operation_id]=future
    def forget(done):
        with FUTURES_LOCK:
            if FUTURES.get(operation_id) is done:
                FUTURES.pop(operation_id,None)
    future.add_done_callback(forget)


def schedule_idempotent(entries, create, ttl=90):
    """Atomically create/schedule a mutation once per idempotency token."""
    now = datetime.now(timezone.utc).timestamp()
    with REGISTRY_LOCK:
        for token, item in list(REGISTRY.items()):
            if item["expires"] <= now:
                REGISTRY.pop(token, None)
        present=[REGISTRY.get(token) for token, _ in entries]
        valid=[item is not None and item["expires"] > now for item in present]
        if any(valid) and not all(valid):
            raise IdempotencyConflict("Idempotency-Key уже использован для другого набора операций")
        if entries and all(
            (item := REGISTRY.get(token)) is not None
            and item["signature"] == signature
            for token, signature in entries
        ):
            return [REGISTRY[token]["operation_id"] for token, _ in entries], True
        if any(valid):
            raise IdempotencyConflict("Idempotency-Key уже использован с другими параметрами запроса")
        operation_ids = create()
        if entries:
            expires = now + ttl
            for (token, signature), operation_id in zip(entries, operation_ids):
                REGISTRY[token] = {"signature": signature, "operation_id": operation_id, "expires": expires}
        return operation_ids, False


def validate_namespace(value):
    if not isinstance(value, str) or not K8S_NAME.fullmatch(value):
        raise ValueError("Укажите namespace в формате DNS-метки")
    return value


def validate_image_name(value):
    if (not isinstance(value, str) or not IMAGE_NAME.fullmatch(value)
            or ".." in value or value.startswith(("/", "."))):
        raise ValueError("Укажите допустимое имя контейнерного образа")
    return value


def refresh_federated_app(app_id):
    federated=STORE.get_federated_app(app_id)
    if not federated:
        return None
    ready_total=0
    failed=False
    pending=False
    assigned=[target for target in federated["targets"] if target["desired_replicas"]>0]
    for target in assigned:
        cluster=STORE.get_cluster(target["cluster_id"])
        if not cluster:
            STORE.update_federated_target(app_id,target["cluster_id"],"failed","Кластер отключён",0)
            failed=True
            continue
        try:
            workloads=KUBE.workloads(cluster["context"])
            deployment=next((item for item in workloads["deployments"]
                if item["name"]==federated["name"] and item["namespace"]==federated["namespace"]),None)
            if not deployment:
                status,message,ready="missing","Deployment ещё не найден в Kubernetes API",0
                pending=True
            else:
                ready=deployment["ready"]
                ready_total+=ready
                if ready>=target["desired_replicas"]:
                    status,message="ready",f'{ready}/{target["desired_replicas"]} реплик готовы'
                elif ready:
                    status,message="partial",f'{ready}/{target["desired_replicas"]} реплик готовы'
                    pending=True
                else:
                    status,message="pending",f'Ожидаются {target["desired_replicas"]} реплики'
                    pending=True
            STORE.update_federated_target(app_id,target["cluster_id"],status,message,ready)
        except CommandFailure as exc:
            STORE.update_federated_target(app_id,target["cluster_id"],"unreachable",str(exc),0)
            failed=True
    if not assigned:
        aggregate="unschedulable"
    elif failed and ready_total:
        aggregate="partial"
    elif failed:
        aggregate="failed"
    elif pending:
        aggregate="partial" if ready_total else "provisioning"
    elif federated["unplaced_replicas"]:
        aggregate="partial"
    else:
        aggregate="ready"
    STORE.update_federated_status(app_id,aggregate)
    return STORE.get_federated_app(app_id)


def schedule_federated_targets(federated, targets):
    operations=[]
    resources_by_target={target["cluster_id"]:build_federated_resources(
        federated["id"],federated["name"],federated["namespace"],federated["image"],
        target["desired_replicas"],federated.get("port"),federated["cpu_per_replica"],
        federated["memory_gib_per_replica"]) for target in targets if target["desired_replicas"]>0}
    for target in targets:
        if target["desired_replicas"]<=0:
            continue
        cluster=STORE.get_cluster(target["cluster_id"])
        details=json.dumps({"federated_app_id":federated["id"],"desired_replicas":target["desired_replicas"]},ensure_ascii=False)
        operation_id=STORE.create_operation(cluster["id"],"Синхронизация федеративного приложения",details)
        def succeeded(_, app_id=federated["id"], cluster_id=cluster["id"], replicas=target["desired_replicas"]):
            STORE.update_federated_target(app_id,cluster_id,"applied","Манифест принят Kubernetes API")
        def failed(error, app_id=federated["id"], cluster_id=cluster["id"]):
            STORE.update_federated_target(app_id,cluster_id,"failed",str(error))
        operation_task(operation_id,
            lambda c=cluster,r=resources_by_target[target["cluster_id"]]:KUBE.apply_resources(c["context"],r),
            succeeded,failed)
        operations.append(operation_id)
    return operations


def execute_cluster_action(cluster, action, data):
    context = cluster["context"]
    if action == "sync":
        return KUBE.inspect_cluster(context)["message"]
    if action == "scale":
        namespace, name = data["namespace"], data["name"]
        KUBE.run(context, "-n", namespace, "scale", f"deployment/{name}", f"--replicas={data['replicas']}")
        return KUBE.run(context, "-n", namespace, "rollout", "status", f"deployment/{name}", "--timeout=60s", timeout=75)
    if action == "restart":
        namespace, name = data["namespace"], data["name"]
        KUBE.run(context, "-n", namespace, "rollout", "restart", f"deployment/{name}")
        return KUBE.run(context, "-n", namespace, "rollout", "status", f"deployment/{name}", "--timeout=60s", timeout=75)
    if action == "delete-deployment":
        namespace, name = data["namespace"], data["name"]
        if data.get("confirmation") != name:
            raise ValueError("Для подтверждения введите точное имя deployment")
        return KUBE.run(context, "-n", namespace, "delete", "deployment", name,
                        "--wait=true", "--timeout=60s", timeout=75)
    if action in ("cordon", "uncordon"):
        KUBE.run(context, action, data["node"])
        return f"Узел {data['node']}: {action} выполнен"
    raise ValueError("Операция не поддерживается")


class Handler(BaseHTTPRequestHandler):
    server_version = "KubeFederator/2.0"

    def log_message(self, fmt, *args):
        status = args[1] if len(args) > 1 else "?"
        size = args[2] if len(args) > 2 else "-"
        print(f"[{self.log_date_time_string()}] {self.client_address[0]} {status} {size} {fmt % args if args else fmt}")

    def reply(self, body, status=200, headers=None):
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(raw)

    def set_session_cookie(self, token, max_age=SESSION_TTL_SECONDS):
        value = f"{SESSION_COOKIE}={token}; Path=/; HttpOnly; SameSite=Strict; Max-Age={max_age}"
        self.send_header("Set-Cookie", value)

    def current_user(self):
        cookie = self.headers.get("Cookie", "")
        token = next((part.strip().partition("=")[2] for part in cookie.split(";")
                      if part.strip().startswith(f"{SESSION_COOKIE}=")), "")
        if not token:
            return None
        now = datetime.now(timezone.utc).timestamp()
        with SESSION_LOCK:
            session = SESSIONS.get(token)
            if not session or session["expires"] <= now:
                SESSIONS.pop(token, None)
                return None
            return {"username": session["username"], "name": session["name"], "role": session["role"]}

    def require_user(self, role=None):
        user = self.current_user()
        if not user:
            self.reply({"error": "Требуется вход в систему", "code": "authentication_required"}, 401)
            return None
        if role and user["role"] != role:
            self.reply({"error": "Для этого действия необходим профиль администратора", "code": "administrator_required"}, 403)
            return None
        return user

    def login(self, body):
        address = self.client_address[0]
        now = datetime.now(timezone.utc).timestamp()
        attempts = [stamp for stamp in LOGIN_FAILURES.get(address, []) if now - stamp < 300]
        if len(attempts) >= 5:
            self.reply({"error": "Слишком много попыток входа. Повторите через пять минут."}, 429)
            return
        username = body.get("username") or body.get("login")
        password = body.get("password")
        account = PASSWORDS.get(username) if isinstance(username, str) else None
        expected = account["password"] if account else "invalid-profile-password"
        valid = isinstance(password, str) and hmac.compare_digest(
            hashlib.sha256(password.encode("utf-8")).digest(),
            hashlib.sha256(expected.encode("utf-8")).digest(),
        )
        if not account or not valid:
            attempts.append(now)
            LOGIN_FAILURES[address] = attempts
            self.reply({"error": "Неверное имя профиля или пароль"}, 401)
            return
        LOGIN_FAILURES.pop(address, None)
        name, role = account["name"], account["role"]
        token = secrets.token_urlsafe(32)
        with SESSION_LOCK:
            SESSIONS[token] = {"username": username, "name": name, "role": role,
                               "expires": now + SESSION_TTL_SECONDS}
        raw = json.dumps({"authenticated": True, "username": username, "name": name,
                          "role": role, "expires_in": SESSION_TTL_SECONDS}, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.set_session_cookie(token)
        self.end_headers()
        self.wfile.write(raw)

    def read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length > 65536:
            raise ValueError("Размер запроса превышает 64 КБ")
        try:
            return json.loads(self.rfile.read(length) or b"{}")
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise ValueError("Переданы некорректные данные JSON") from exc

    def authorize_local_origin(self):
        origin = self.headers.get("Origin")
        server_port = self.server.server_port
        if origin and origin not in (f"http://127.0.0.1:{server_port}", f"http://localhost:{server_port}"):
            self.reply({"error": "Запросы к локальной панели разрешены только с ее собственного адреса"}, 403)
            return False
        return True

    def prerequisites(self):
        return {"kubectl": KUBE.available(), "kind": KIND.available(), "docker": KIND.docker_available(),
                "allow_production_mutations": ALLOW_PRODUCTION_MUTATIONS}

    def do_GET(self):
        path = urlparse(self.path).path
        demo = demo_mode_requested(self.path)
        try:
            if path == "/api/session":
                user = self.current_user()
                self.reply({"authenticated": bool(user), **(user or {})})
            elif path == "/api/health":
                self.reply({"status": "ok", "mode": "live", "database": "sqlite", "demo_mode_available":True,"time": iso_now(),
                            "version": self.server_version, "queue_workers": 4})
            elif path.startswith("/api/") and not self.require_user():
                return
            elif path == "/api/prerequisites":
                if demo:
                    self.reply({**self.prerequisites(),"contexts":[{"name":item["context"],"registered":True,"synthetic":True} for item in DEMO_CLUSTERS],"registered":[],"mode":"demo"});return
                contexts = KUBE.contexts() if KUBE.available() else []
                self.reply({**self.prerequisites(), "contexts": contexts, "registered": STORE.list_clusters()})
            elif path == "/api/overview":
                clusters = [dict(item) for item in DEMO_CLUSTERS] if demo else KUBE.federation_snapshot(STORE.list_clusters())
                operations = DEMO_OPERATIONS if demo else STORE.list_operations(limit=8)
                self.reply({"clusters": clusters, "summary": build_demo_summary(clusters) if demo else KUBE.summary(clusters),
                            "operations": operations, "prerequisites": self.prerequisites(),"mode":"demo" if demo else "live"})
            elif path == "/api/contexts":
                if demo:
                    self.reply([{"name":item["context"],"registered":True,"synthetic":True} for item in DEMO_CLUSTERS]);return
                known = {c["context"] for c in STORE.list_clusters()}
                self.reply([{"name": name, "registered": name in known} for name in KUBE.contexts()])
            elif path == "/api/clusters":
                self.reply([dict(item) for item in DEMO_CLUSTERS] if demo else KUBE.federation_snapshot(STORE.list_clusters()))
            elif path == "/api/federations":
                if demo:
                    self.reply(DEMO_FEDERATED_APPS);return
                self.reply([refresh_federated_app(item["id"]) for item in STORE.list_federated_apps()]);return
            elif path.startswith("/api/federations/"):
                app_id=path.strip("/").split("/")[2]
                item=next((x for x in DEMO_FEDERATED_APPS if x["id"]==app_id),None) if demo else refresh_federated_app(app_id)
                self.reply(item or {"error":"Федеративное приложение не найдено"},200 if item else 404);return
            elif path == "/api/operations":
                self.reply(DEMO_OPERATIONS if demo else STORE.list_operations(limit=100))
            elif path.startswith("/api/operations/"):
                op_id=path.rsplit("/", 1)[-1]
                item=next((operation for operation in DEMO_OPERATIONS if operation["id"]==op_id),None) if demo else STORE.get_operation(op_id)
                self.reply(item or {"error": "Операция не найдена"}, 200 if item else 404)
            elif path.startswith("/api/clusters/") and path.endswith("/workloads"):
                cid = path.strip("/").split("/")[2]
                cluster = STORE.get_cluster(cid)
                if demo and cid in DEMO_WORKLOADS:
                    self.reply(DEMO_WORKLOADS[cid]);return
                if demo:
                    self.reply({"error":"Демонстрационный кластер не найден"},404);return
                if not cluster:
                    self.reply({"error": "Кластер не зарегистрирован"}, 404); return
                self.reply(KUBE.workloads(cluster["context"]))
            elif path.startswith("/api/clusters/") and path.endswith("/events"):
                cid = path.strip("/").split("/")[2]
                cluster = STORE.get_cluster(cid)
                if demo and cid in DEMO_EVENTS:
                    self.reply(DEMO_EVENTS[cid]);return
                if demo:
                    self.reply({"error":"Демонстрационные события для профиля не найдены"},404);return
                if not cluster:
                    self.reply({"error": "Кластер не зарегистрирован"}, 404); return
                self.reply(KUBE.events(cluster["context"]))
            elif path.startswith("/api/clusters/") and path.endswith("/logs"):
                parts=path.strip("/").split("/")
                if len(parts)!=7 or parts[3]!="pods" or parts[6]!="logs":
                    self.reply({"error":"Некорректный маршрут логов Pod"},400);return
                from urllib.parse import unquote
                cid,namespace,pod=parts[2],unquote(parts[4]),unquote(parts[5])
                if demo:
                    known_pods={item["name"] for item in DEMO_WORKLOADS.get(cid,{"pods":[]})["pods"] if item["namespace"]==namespace}
                    if pod not in known_pods:
                        self.reply({"error":"Демонстрационный Pod не найден"},404);return
                    self.reply({"namespace":namespace,"pod":pod,"logs":DEMO_LOGS});return
                cluster=STORE.get_cluster(cid)
                if not cluster:
                    self.reply({"error":"Кластер не зарегистрирован"},404);return
                if not K8S_NAME.fullmatch(namespace) or not K8S_NAME.fullmatch(pod):
                    self.reply({"error":"Некорректный namespace или Pod"},400);return
                self.reply({"namespace":namespace,"pod":pod,"logs":KUBE.pod_logs(cluster["context"],namespace,pod)})
            elif path.startswith("/api/clusters/"):
                if demo:
                    parts = path.strip("/").split("/")
                    if len(parts) != 3:
                        self.reply({"error":"Демонстрационный маршрут не найден"},404);return
                    cid = parts[2]
                    if cid in DEMO_NODES:
                        self.reply(DEMO_NODES[cid]);return
                    self.reply({"error":"Демонстрационный кластер не найден"},404);return
                cid = path.strip("/").split("/")[2]
                cluster = STORE.get_cluster(cid)
                if not cluster:
                    self.reply({"error": "Кластер не зарегистрирован"}, 404); return
                self.reply(KUBE.inspect_cluster(cluster["context"]))
            else:
                self.static(path)
        except CommandFailure as exc:
            self.reply({"error": str(exc), "code": "provider_unavailable"}, 503)
        except Exception as exc:
            self.reply({"error": str(exc) or "Внутренняя ошибка"}, 500)

    def static(self, path):
        names = {"/": "index.html", "/index.html": "index.html", "/styles.css": "styles.css", "/operations.css": "operations.css", "/app.js": "app.js", "/federations.js": "federations.js"}
        name = names.get(path)
        if not name:
            self.send_error(404); return
        data = (WEB / name).read_bytes()
        content_type = "text/html; charset=utf-8" if name.endswith("html") else ("text/css; charset=utf-8" if name.endswith("css") else "text/javascript; charset=utf-8")
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self'; script-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if not self.authorize_local_origin(): return
        path = urlparse(self.path).path
        try:
            if path in {"/api/login", "/api/logout"}:
                body = self.read_json()
                if not isinstance(body, dict):
                    raise ValueError("JSON-запрос должен содержать объект")
                if path == "/api/login":
                    self.login(body)
                    return
                if not self.require_user():
                    return
                self.reply({"authenticated": False}, headers={
                    "Set-Cookie": f"{SESSION_COOKIE}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0"
                })
                return
            if not self.require_user("admin"):
                return
            if demo_mode_requested(self.path):
                self.reply({"error":"Демонстрационный режим доступен только для чтения; переключитесь на рабочий режим"},409);return
            body = self.read_json()
            if not isinstance(body, dict):
                raise ValueError("JSON-запрос должен содержать объект")
            cancel_parts=path.strip("/").split("/")
            if len(cancel_parts)==4 and cancel_parts[:2]==["api","operations"] and cancel_parts[3]=="cancel":
                operation_id=cancel_parts[2]
                operation=STORE.get_operation(operation_id)
                if not operation:
                    self.reply({"error":"Операция не найдена"},404);return
                with FUTURES_LOCK:
                    future=FUTURES.get(operation_id)
                cancelled=bool(future and future.cancel())
                if not cancelled:
                    self.reply({"error":"Операция уже выполняется или завершена; отменить её через панель нельзя"},409);return
                STORE.update_operation(operation_id,"failed","Отменено до начала выполнения")
                self.reply({"operation_id":operation_id,"message":"Операция отменена до запуска"});return
            if path == "/api/federation/deployments":
                name = str(body.get("name", "")).strip().lower()
                namespace = str(body.get("namespace", "default")).strip().lower()
                image = validate_image_name(str(body.get("image", "")).strip())
                replicas = body.get("replicas", 2)
                port = body.get("port")
                ids = body.get("cluster_ids")
                if not DNS_NAME.fullmatch(name) or not K8S_NAME.fullmatch(namespace):
                    raise ValueError("Имя приложения и namespace должны быть DNS-метками")
                if not namespace or len(namespace) > 63:
                    raise ValueError("Имя namespace должно быть не длиннее 63 символов")
                if type(replicas) is not int or not 1 <= replicas <= 50:
                    raise ValueError("Число реплик должно быть от 1 до 50")
                if port is not None and (type(port) is not int or not 1 <= port <= 65535):
                    raise ValueError("Порт Service должен быть от 1 до 65535")
                if not isinstance(ids, list) or not 1 <= len(ids) <= 10 or any(not isinstance(i,str) for i in ids) or len(set(ids)) != len(ids):
                    raise ValueError("Выберите от одного до десяти кластеров")
                registrations={c["id"]:c for c in STORE.list_clusters()}
                if any(i not in registrations for i in ids):
                    self.reply({"error":"Один из кластеров не зарегистрирован"},404);return
                protected=[registrations[i]["name"] for i in ids
                           if registrations[i]["environment"]=="production"]
                if protected and not ALLOW_PRODUCTION_MUTATIONS:
                    self.reply({"error":"Изменения в production заблокированы. Для явно разрешённого локального учебного сценария задайте KF_ALLOW_PRODUCTION_MUTATIONS=1.","clusters":protected},423);return
                idem_key = self.headers.get("Idempotency-Key", "").strip()
                if idem_key and (len(idem_key) > 100 or not re.fullmatch(r"[A-Za-z0-9._:-]+", idem_key)):
                    raise ValueError("Некорректный Idempotency-Key")
                signatures=[json.dumps([cid,namespace,name,image,replicas,port],separators=(",",":")) for cid in ids]
                labels={"app.kubernetes.io/name":name,"app.kubernetes.io/managed-by":"kubefederator"}
                container={"name":name,"image":image,"imagePullPolicy":"IfNotPresent"}
                if port is not None: container["ports"]=[{"name":"http","containerPort":port,"protocol":"TCP"}]
                resources=[]
                if namespace != "default":
                    resources.append({"apiVersion":"v1","kind":"Namespace","metadata":{"name":namespace}})
                resources.append({"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":name,"namespace":namespace,"labels":labels},
                    "spec":{"replicas":replicas,"selector":{"matchLabels":{"app.kubernetes.io/name":name}},
                    "template":{"metadata":{"labels":labels},"spec":{"containers":[container]}}}})
                if port is not None:
                    resources.append({"apiVersion":"v1","kind":"Service","metadata":{"name":name,"namespace":namespace,"labels":labels},
                        "spec":{"type":"ClusterIP","selector":{"app.kubernetes.io/name":name},"ports":[{"name":"http","port":port,"targetPort":port,"protocol":"TCP"}]}})
                def create_deployments():
                    created=[]
                    for cid in ids:
                        cluster=registrations[cid]
                        details=json.dumps({"namespace":namespace,"name":name,"image":image,"replicas":replicas,"port":port},ensure_ascii=False)
                        oid=STORE.create_operation(cid,"Развёртывание приложения в выбранном кластере",details)
                        operation_task(oid,lambda c=cluster:KUBE.apply_resources(c["context"],resources))
                        created.append(oid)
                    return created
                entries=[(f"{idem_key}:{cid}",signature) for cid,signature in zip(ids,signatures)] if idem_key else []
                created,repeated=schedule_idempotent(entries,create_deployments)
                message="Повторный запрос сопоставлен с уже запущенным развёртыванием" if repeated else f"Развёртывание {namespace}/{name} запущено в {len(created)} кластере(ах)"
                self.reply({"operation_ids":created,"message":message},202);return
            if path == "/api/federations":
                name=str(body.get("name","")).strip().lower()
                namespace=str(body.get("namespace","default")).strip().lower()
                image=validate_image_name(str(body.get("image","")).strip())
                total_replicas=body.get("total_replicas",2)
                port=body.get("port")
                selector=validate_labels(body.get("selector",{}))
                cpu=body.get("cpu_per_replica",0)
                memory=body.get("memory_gib_per_replica",0)
                require_ready=body.get("require_ready",True)
                strategy=body.get("strategy","capacity")
                if not DNS_NAME.fullmatch(name) or not K8S_NAME.fullmatch(namespace):
                    raise ValueError("Имя приложения и namespace должны быть DNS-метками")
                if type(total_replicas) is not int or not 1<=total_replicas<=100:
                    raise ValueError("Общий бюджет реплик должен быть от 1 до 100")
                if port is not None and (type(port) is not int or not 1<=port<=65535):
                    raise ValueError("Порт Service должен быть от 1 до 65535")
                if type(require_ready) is not bool:
                    raise ValueError("require_ready должен быть булевым значением")
                if strategy not in {"capacity","even"}:
                    raise ValueError("Выберите стратегию capacity или even")
                if type(cpu) not in {int,float} or not math.isfinite(cpu) or not 0<=cpu<=64:
                    raise ValueError("CPU на реплику должен быть числом от 0 до 64 ядер")
                if type(memory) not in {int,float} or not math.isfinite(memory) or not 0<=memory<=1024:
                    raise ValueError("RAM на реплику должен быть числом от 0 до 1024 ГиБ")
                if round(cpu*1000)!=cpu*1000 or round(memory*1024)!=memory*1024:
                    raise ValueError("CPU задаётся с точностью до 1m, RAM — до 1Mi")
                snapshots=KUBE.federation_snapshot(STORE.list_clusters())
                placements,unplaced=select_and_place(snapshots,selector,total_replicas,cpu,memory,require_ready,strategy)
                assigned=[target for target in placements if target["desired_replicas"]>0]
                registrations={cluster["id"]:cluster for cluster in STORE.list_clusters()}
                protected=[registrations[target["cluster_id"]]["name"] for target in assigned
                           if registrations[target["cluster_id"]]["environment"]=="production"]
                if protected and not ALLOW_PRODUCTION_MUTATIONS:
                    self.reply({"error":"Политика размещения выбрала production-кластеры; мутации там заблокированы.",
                                "clusters":protected},423);return
                idem_key=self.headers.get("Idempotency-Key","").strip()
                if idem_key and (len(idem_key)>100 or not re.fullmatch(r"[A-Za-z0-9._:-]+",idem_key)):
                    raise ValueError("Некорректный Idempotency-Key")
                signature=json.dumps([name,namespace,image,total_replicas,port,selector,cpu,memory,require_ready,strategy],
                                    ensure_ascii=False,sort_keys=True,separators=(",",":"))
                def create_federated():
                    app_data={"name":name,"namespace":namespace,"image":image,"port":port,
                        "total_replicas":total_replicas,"selector":selector,"cpu_per_replica":cpu,
                        "memory_gib_per_replica":memory,"require_ready":require_ready,
                        "strategy":strategy,"unplaced_replicas":unplaced}
                    app_id=STORE.create_federated_app(app_data,placements)
                    STORE.set_federated_unplaced(app_id,unplaced)
                    federated=STORE.get_federated_app(app_id)
                    if assigned:
                        schedule_federated_targets(federated,placements)
                        STORE.update_federated_status(app_id,"provisioning")
                    else:
                        STORE.update_federated_status(app_id,"unschedulable")
                    STORE.audit(None,"Создание федеративного приложения",
                        f"{name}: {sum(t['desired_replicas'] for t in placements)} размещено, {unplaced} не размещено","succeeded" if not unplaced else "failed")
                    return [app_id]
                ids,repeated=schedule_idempotent([(idem_key,signature)] if idem_key else [],create_federated)
                result=STORE.get_federated_app(ids[0]) or {"id":ids[0]}
                self.reply({"id":ids[0],"status":result["status"],"placements":result.get("targets",[]),
                    "unplaced_replicas":result.get("unplaced_replicas",unplaced),
                    "message":"Повторный запрос вернул существующий федеративный объект" if repeated else "Федеративное приложение создано; синхронизация запущена"},202);return
            if path.startswith("/api/federations/") and path.endswith("/sync"):
                app_id=path.strip("/").split("/")[2]
                federated=STORE.get_federated_app(app_id)
                if not federated:
                    self.reply({"error":"Федеративное приложение не найдено"},404);return
                active=[target for target in federated["targets"] if target["desired_replicas"]>0]
                if not active:
                    self.reply({"error":"Нет размещённых реплик для синхронизации"},409);return
                protected=[target["cluster_name"] for target in active
                           if (cluster:=STORE.get_cluster(target["cluster_id"])) and cluster["environment"]=="production"]
                if protected and not ALLOW_PRODUCTION_MUTATIONS:
                    self.reply({"error":"Синхронизация затронет production-кластеры, где мутации заблокированы.","clusters":protected},423);return
                idem_key=self.headers.get("Idempotency-Key","").strip()
                if idem_key and (len(idem_key)>100 or not re.fullmatch(r"[A-Za-z0-9._:-]+",idem_key)):
                    raise ValueError("Некорректный Idempotency-Key")
                entries=[(f"{idem_key}:{target['cluster_id']}",json.dumps(
                    ["federation-sync",app_id,target["cluster_id"],target["desired_replicas"]],
                    separators=(",",":"))) for target in active] if idem_key else []
                def create_sync():
                    for target in active:
                        STORE.update_federated_target(app_id,target["cluster_id"],"syncing","Повторно применяем желаемое состояние")
                    operation_ids=schedule_federated_targets(federated,active)
                    STORE.update_federated_status(app_id,"provisioning")
                    return operation_ids
                ids,repeated=schedule_idempotent(entries,create_sync)
                message=("Повторный запрос сопоставлен с уже запущенной синхронизацией" if repeated
                         else f"Повторная синхронизация запущена для {len(ids)} кластеров")
                self.reply({"operation_ids":ids,"message":message},202);return
            if path.startswith("/api/clusters/") and path.endswith("/labels"):
                cid=path.strip("/").split("/")[2]
                cluster=STORE.get_cluster(cid)
                if not cluster:
                    self.reply({"error":"Кластер не зарегистрирован"},404);return
                labels=validate_labels(body.get("labels",{}))
                reserved={"environment","provider","region"}
                if reserved.intersection(labels):
                    raise ValueError("Метки environment, provider и region задаются профилем кластера")
                if not STORE.update_cluster_labels(cid,labels):
                    self.reply({"error":"Кластер не зарегистрирован"},404);return
                STORE.audit(cid,"Изменение меток кластера",json.dumps(labels,ensure_ascii=False),"succeeded")
                self.reply({"cluster_id":cid,"labels":STORE.get_cluster(cid)["labels"],"message":"Метки кластера сохранены"});return
            if path == "/api/clusters/import":
                context = body.get("context")
                name = str(body.get("name") or context or "").strip()
                region = str(body.get("region") or "Не указан").strip()
                environment = body.get("environment", "development")
                if context not in KUBE.contexts():
                    self.reply({"error": "Контекст отсутствует в текущем kubeconfig"}, 404); return
                if not isinstance(context,str) or not context or not name or len(name) > 60 or len(region) > 100 or environment not in {"production", "staging", "development"}:
                    self.reply({"error": "Проверьте имя, регион и среду кластера"}, 400); return
                KUBE.run(context, "get", "--raw=/version", timeout=12)
                cid = STORE.register_cluster(name, context, region, environment, "kubeconfig")
                STORE.audit(cid, "Подключение контекста", f"Контекст {context} подключен", "succeeded")
                self.reply({"id": cid, "message": "Кластер подключен и проверен через Kubernetes API"}, 201); return
            if path == "/api/clusters/kind":
                name = str(body.get("name", "")).strip().lower()
                workers = body.get("workers", 2)
                environment = body.get("environment", "development")
                region = str(body.get("region") or "Локальная площадка").strip()
                if not DNS_NAME.fullmatch(name) or name.startswith("kind-"):
                    self.reply({"error": "Имя должно быть DNS-меткой длиной до 40 символов"}, 400); return
                if type(workers) is not int or not 1 <= workers <= 10:
                    self.reply({"error": "Число worker-узлов должно быть от 1 до 10"}, 400); return
                if environment not in {"production", "staging", "development"}:
                    self.reply({"error": "Недопустимая среда"}, 400); return
                if len(region)>100:
                    self.reply({"error":"Название площадки должно быть не длиннее 100 символов"},400);return
                if not KIND.available() or not KIND.docker_available():
                    self.reply({"error": "Для создания кластера нужны запущенный Docker Engine и установленный kind"}, 503); return
                if environment == "production" and not ALLOW_PRODUCTION_MUTATIONS:
                    self.reply({"error":"Создание кластеров с меткой production заблокировано без KF_ALLOW_PRODUCTION_MUTATIONS=1."},423);return
                cid = STORE.register_cluster(name, "kind-"+name, region, environment, "kind")
                oid = STORE.create_operation(cid, "Создание локального кластера", f"kind create cluster --name {name}")
                def create_cluster(): return KIND.create(name, workers)
                operation_task(oid, create_cluster, lambda _: STORE.audit(cid, "Кластер создан", f"kind-{name} доступен в kubeconfig", "succeeded"), lambda _: STORE.remove_cluster(cid))
                self.reply({"operation_id": oid, "message": "Развёртывание кластера запущено"}, 202); return
            if path.startswith("/api/clusters/") and path.endswith("/operations"):
                cid = path.strip("/").split("/")[2]
                cluster = STORE.get_cluster(cid)
                if not cluster:
                    self.reply({"error": "Кластер не зарегистрирован"}, 404); return
                action = body.get("action")
                allowed = {"sync", "scale", "restart", "delete-deployment", "cordon", "uncordon"}
                if action not in allowed:
                    self.reply({"error": "Операция не поддерживается"}, 400); return
                if cluster["environment"]=="production" and action!="sync" and not ALLOW_PRODUCTION_MUTATIONS:
                    self.reply({"error":"Изменяющие операции в production заблокированы. Для явно разрешённого локального учебного сценария задайте KF_ALLOW_PRODUCTION_MUTATIONS=1."},423);return
                idem_key = self.headers.get("Idempotency-Key", "").strip()
                if idem_key and (len(idem_key) > 100 or not re.fullmatch(r"[A-Za-z0-9._:-]+", idem_key)):
                    raise ValueError("Некорректный Idempotency-Key")
                data = body.get("data") or {}
                if not isinstance(data, dict):
                    raise ValueError("Параметры операции должны быть JSON-объектом")
                if action in {"scale", "restart", "delete-deployment"}:
                    validate_namespace(data.get("namespace"))
                    if not isinstance(data.get("name"), str) or not K8S_NAME.fullmatch(data["name"]):
                        raise ValueError("Некорректное имя deployment")
                    if action == "scale" and (type(data.get("replicas")) is not int or not 0 <= data["replicas"] <= 50):
                        raise ValueError("Число реплик должно быть от 0 до 50")
                    if action == "delete-deployment" and data.get("confirmation") != data["name"]:
                        self.reply({"error": "Для удаления введите точное имя deployment"}, 400); return
                if action in {"cordon", "uncordon"} and (not isinstance(data.get("node"), str) or not DNS_NAME.fullmatch(data["node"])):
                    raise ValueError("Некорректное имя узла")
                if action in {"cordon", "uncordon"}:
                    try: node_names={node["name"] for node in KUBE.inspect_cluster(cluster["context"])["nodes"]}
                    except CommandFailure as exc: self.reply({"error":str(exc)},503);return
                    if data["node"] not in node_names:
                        self.reply({"error":"Узел не найден в выбранном кластере"},404);return
                if action in {"scale", "restart", "delete-deployment"}:
                    try: workload_names={row["name"] for row in KUBE.workloads(cluster["context"])["deployments"] if row["namespace"]==data["namespace"]}
                    except CommandFailure as exc: self.reply({"error":str(exc)},503);return
                    if data["name"] not in workload_names:
                        self.reply({"error":"Deployment не найден в указанном namespace выбранного кластера"},404);return
                labels = {"sync":"Синхронизация состояния", "scale":"Изменение числа реплик", "restart":"Перезапуск workload", "delete-deployment":"Удаление deployment", "cordon":"Запрет планирования на узел", "uncordon":"Возобновление планирования на узел"}
                signature=json.dumps([cid,action,data],sort_keys=True,separators=(",",":"))
                def create_action():
                    oid=STORE.create_operation(cid,labels[action],json.dumps(data,ensure_ascii=False))
                    operation_task(oid,lambda:execute_cluster_action(cluster,action,data))
                    return [oid]
                operation_ids,repeated=schedule_idempotent([(idem_key,signature)] if idem_key else [],create_action)
                message="Повторный запрос сопоставлен с уже созданной операцией" if repeated else "Операция поставлена в очередь"
                self.reply({"operation_id":operation_ids[0],"message":message},202);return
            self.reply({"error": "Маршрут не найден"}, 404)
        except IdempotencyConflict as exc:
            self.reply({"error": str(exc)}, 409)
        except ValueError as exc:
            self.reply({"error": str(exc)}, 400)
        except CommandFailure as exc:
            self.reply({"error": str(exc)}, 503)
        except sqlite3.IntegrityError:
            self.reply({"error": "Кластер с таким контекстом или именем уже зарегистрирован"}, 409)
        except Exception as exc:
            self.reply({"error": str(exc) or "Внутренняя ошибка"}, 500)

    def do_DELETE(self):
        if not self.authorize_local_origin(): return
        if not self.require_user("admin"):
            return
        if demo_mode_requested(self.path):
            self.reply({"error":"В демонстрационном режиме изменение и удаление кластеров запрещено"},409);return
        parts = urlparse(self.path).path.strip("/").split("/")
        if len(parts) != 3 or parts[:2] != ["api", "clusters"]:
            self.reply({"error": "Маршрут не найден"}, 404); return
        cluster = STORE.get_cluster(parts[2])
        if not cluster:
            self.reply({"error": "Кластер не зарегистрирован"}, 404); return
        try:
            body = self.read_json()
            if not isinstance(body, dict):
                raise ValueError("JSON-запрос должен содержать объект")
            if cluster["environment"]=="production" and not ALLOW_PRODUCTION_MUTATIONS:
                self.reply({"error":"Отключение или удаление production-кластера заблокировано без KF_ALLOW_PRODUCTION_MUTATIONS=1."},423);return
            if cluster["provider"] == "kind":
                if body.get("confirmation") != cluster["name"]:
                    self.reply({"error": "Для удаления кластера введите точное имя"}, 400); return
                if not KIND.available():
                    self.reply({"error": "Команда kind не найдена"}, 503); return
                oid = STORE.create_operation(cluster["id"], "Удаление локального кластера", f"kind delete cluster --name {cluster['name']}")
                operation_task(oid, lambda: KIND.delete(cluster["name"]), lambda _: STORE.remove_cluster(cluster["id"]))
                self.reply({"operation_id": oid, "message": "Удаление кластера поставлено в очередь"}, 202)
            else:
                STORE.audit(cluster["id"], "Отключение контекста", f"Регистрация контекста {cluster['context']} удалена; сам кластер не изменялся", "succeeded")
                STORE.remove_cluster(cluster["id"])
                self.reply({"message": "Регистрация удалена; Kubernetes-кластер не изменялся"})
        except ValueError as exc:
            self.reply({"error": str(exc)}, 400)
        except Exception as exc:
            self.reply({"error": str(exc)}, 500)


if __name__ == "__main__":
    server = None
    last_error = None
    for candidate_port in [PORT, *range(PORT + 1, PORT + 21)]:
        try:
            server = ThreadingHTTPServer(("127.0.0.1", candidate_port), Handler)
            break
        except OSError as exc:
            last_error = exc
            if exc.errno != errno.EADDRINUSE and getattr(exc, "winerror", None) != 10048:
                raise
    if server is None:
        raise SystemExit(f"Не удалось найти свободный локальный порт рядом с {PORT}: {last_error}")
    url = f"http://127.0.0.1:{server.server_port}"
    STORE.initialize()
    print(f"KubeFederator live console: {url}")
    print("Локальные профили: admin (Администратор), observer (Наблюдатель)")
    print("Постоянные учётные записи (смените через KF_ADMIN_PASSWORD / KF_VIEWER_PASSWORD при необходимости):")
    print(f"  admin / {ADMIN_PASSWORD}")
    print(f"  observer / {VIEWER_PASSWORD}")
    print("Панель доступна только локально; сессии действуют 8 часов.")
    webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nKubeFederator остановлен.")
    finally:
        server.server_close()



