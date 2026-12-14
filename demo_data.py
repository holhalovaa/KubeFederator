"""Synthetic, read-only profiles used by the demo mode."""
DEMO_CLUSTERS = [
    {"id":"demo-eu","name":"prod-eu-central","context":"demo://prod-eu-central","region":"eu-central-1","environment":"production","provider":"demo","connected":True,"status":"online","version":"v1.31.4","node_count":3,"ready_nodes":3,"cpu_capacity_cores":14.0,"memory_capacity_bytes":58*1024**3,"error":None},
    {"id":"demo-us","name":"staging-us-east","context":"demo://staging-us-east","region":"us-east-1","environment":"staging","provider":"demo","connected":True,"status":"degraded","version":"v1.30.8","node_count":2,"ready_nodes":1,"cpu_capacity_cores":7.5,"memory_capacity_bytes":30*1024**3,"error":None},
    {"id":"demo-edge","name":"edge-north","context":"demo://edge-north","region":"ru-central-1","environment":"development","provider":"demo","connected":False,"status":"unreachable","version":"—","node_count":0,"ready_nodes":0,"cpu_capacity_cores":0,"memory_capacity_bytes":0,"error":"Демо-инцидент: превышено время ответа API"},
]
DEMO_OPERATIONS = [
    {"id":"demo-op-01","cluster_id":"demo-eu","cluster_name":"prod-eu-central","action":"Синхронизация состояния","details":"GET /api/clusters/demo-eu","status":"succeeded","message":"Получены данные Kubernetes API: 3/3 узлов готовы","created_at":"2026-12-13T10:42:00+00:00","finished_at":"2026-12-13T10:42:02+00:00"},
    {"id":"demo-op-02","cluster_id":"demo-us","cluster_name":"staging-us-east","action":"Изменение числа реплик","details":"{\"namespace\":\"store\",\"name\":\"catalog-api\",\"replicas\":4}","status":"running","message":"Ожидание готовности новых Pod после обновления Deployment","created_at":"2026-12-13T10:39:00+00:00","finished_at":None},
    {"id":"demo-op-03","cluster_id":"demo-edge","cluster_name":"edge-north","action":"Получение состояния кластера","details":"kubectl get nodes","status":"failed","message":"Демо-инцидент: API недоступен, проверьте соединение и credentials","created_at":"2026-12-13T10:33:00+00:00","finished_at":"2026-12-13T10:33:10+00:00"},
    {"id":"demo-op-04","cluster_id":"demo-eu","cluster_name":"prod-eu-central","action":"Развёртывание приложения по федерации","details":"{\"namespace\":\"store\",\"name\":\"checkout-web\",\"image\":\"nginx:1.27\",\"replicas\":3,\"port\":8080}","status":"succeeded","message":"deployment.apps/checkout-web configured; service/checkout-web configured","created_at":"2026-12-13T10:21:00+00:00","finished_at":"2026-12-13T10:21:07+00:00"},
    {"id":"demo-op-05","cluster_id":"demo-eu","cluster_name":"prod-eu-central","action":"Cordon узла","details":"node-eu-worker-02","status":"succeeded","message":"Узел node-eu-worker-02 переведён в режим unschedulable","created_at":"2026-12-13T09:52:00+00:00","finished_at":"2026-12-13T09:52:01+00:00"},
]
DEMO_NODES = {
    "demo-eu":{"context":"demo://prod-eu-central","status":"online","node_count":3,"ready_nodes":3,"version":"v1.31.4","cpu_capacity_cores":14.0,"memory_capacity_bytes":58*1024**3,"message":"Демонстрационные данные","nodes":[
        {"name":"node-eu-cp-01","role":"control-plane","ready":True,"version":"v1.31.4","created_at":"2026-09-10T09:00:00Z","unschedulable":False,"cpu_capacity":"4","memory_capacity":"16Gi","conditions":[]},
        {"name":"node-eu-worker-01","role":"worker","ready":True,"version":"v1.31.4","created_at":"2026-09-10T09:02:00Z","unschedulable":False,"cpu_capacity":"8","memory_capacity":"32Gi","conditions":[]},
        {"name":"node-eu-worker-02","role":"worker","ready":True,"version":"v1.31.4","created_at":"2026-09-10T09:04:00Z","unschedulable":True,"cpu_capacity":"8","memory_capacity":"32Gi","conditions":[]} ]},
    "demo-us":{"context":"demo://staging-us-east","status":"degraded","node_count":2,"ready_nodes":1,"version":"v1.30.8","cpu_capacity_cores":7.5,"memory_capacity_bytes":30*1024**3,"message":"Демонстрационные данные: один узел NotReady","nodes":[
        {"name":"node-us-worker-01","role":"worker","ready":True,"version":"v1.30.8","created_at":"2026-08-21T11:00:00Z","unschedulable":False,"cpu_capacity":"8","memory_capacity":"32Gi","conditions":[]},
        {"name":"node-us-worker-02","role":"worker","ready":False,"version":"v1.30.8","created_at":"2026-08-21T11:05:00Z","unschedulable":False,"cpu_capacity":"8","memory_capacity":"32Gi","conditions":[{"type":"Ready","status":"False","reason":"KubeletNotReady"},{"type":"DiskPressure","status":"True","reason":"FreeDiskSpaceLow"}]} ]},
    "demo-edge":{"context":"demo://edge-north","status":"unreachable","node_count":0,"ready_nodes":0,"version":"—","cpu_capacity_cores":0,"memory_capacity_bytes":0,"message":"Демо-инцидент: контекст недоступен","nodes":[]}
}
DEMO_WORKLOADS = {
    "demo-eu":{"deployments":[
        {"name":"checkout-web","namespace":"store","replicas":3,"ready":3,"available":3,"images":["nginx:1.27"],"created_at":"2026-12-10T09:15:00Z","kind":"Deployment","strategy":"RollingUpdate","conditions":[]},
        {"name":"catalog-api","namespace":"store","replicas":4,"ready":4,"available":4,"images":["ghcr.io/acme/catalog-api:2.8.1"],"created_at":"2026-12-08T14:30:00Z","kind":"Deployment","strategy":"RollingUpdate","conditions":[]},
        {"name":"redis-cache","namespace":"platform","replicas":1,"ready":1,"available":1,"images":["redis:7.4-alpine"],"created_at":"2026-11-29T08:12:00Z","kind":"Deployment","strategy":"Recreate","conditions":[]}],"pods":[
        {"name":"checkout-web-6c8dd7d6b7-2k9fz","namespace":"store","phase":"Running","node":"node-eu-worker-01","restarts":0,"reason":""},
        {"name":"checkout-web-6c8dd7d6b7-bh5pw","namespace":"store","phase":"Running","node":"node-eu-worker-02","restarts":0,"reason":""},
        {"name":"catalog-api-7d4d7f95c6-9vrrq","namespace":"store","phase":"Running","node":"node-eu-worker-01","restarts":1,"reason":""},
        {"name":"redis-cache-5d77f8968c-w2s7q","namespace":"platform","phase":"Running","node":"node-eu-cp-01","restarts":0,"reason":""}],"summary":{"deployments":3,"pods":4,"unhealthy_pods":0,"pod_phases":{"Running":4}}},
    "demo-us":{"deployments":[
        {"name":"catalog-api","namespace":"store","replicas":4,"ready":2,"available":2,"images":["ghcr.io/acme/catalog-api:2.8.1"],"created_at":"2026-12-11T12:10:00Z","kind":"Deployment","strategy":"RollingUpdate","conditions":[{"type":"Available","status":"False","reason":"MinimumReplicasUnavailable","message":"Only 2 of 4 replicas are available"}]},
        {"name":"checkout-web","namespace":"store","replicas":2,"ready":2,"available":2,"images":["nginx:1.27"],"created_at":"2026-12-05T07:22:00Z","kind":"Deployment","strategy":"RollingUpdate","conditions":[]}],"pods":[
        {"name":"catalog-api-7d4d7f95c6-5hk6m","namespace":"store","phase":"Running","node":"node-us-worker-01","restarts":0,"reason":""},
        {"name":"catalog-api-7d4d7f95c6-7l8wk","namespace":"store","phase":"Pending","node":"—","restarts":0,"reason":"Unschedulable"},
        {"name":"checkout-web-6c8dd7d6b7-vwpx6","namespace":"store","phase":"Running","node":"node-us-worker-01","restarts":0,"reason":""}],"summary":{"deployments":2,"pods":3,"unhealthy_pods":1,"pod_phases":{"Running":2,"Pending":1}}},
    "demo-edge":{"deployments":[],"pods":[],"summary":{"deployments":0,"pods":0,"unhealthy_pods":0,"pod_phases":{}}}
}
DEMO_EVENTS = {
    "demo-eu":[{"namespace":"store","type":"Normal","reason":"ScalingReplicaSet","object_kind":"Deployment","object_name":"checkout-web","count":1,"message":"Scaled up replica set checkout-web-6c8dd7d6b7 from 2 to 3","time":"2026-12-13T10:21:02Z"},{"namespace":"store","type":"Normal","reason":"Pulled","object_kind":"Pod","object_name":"catalog-api-7d4d7f95c6-9vrrq","count":1,"message":"Container image already present on machine","time":"2026-12-13T10:19:44Z"}],
    "demo-us":[{"namespace":"store","type":"Warning","reason":"FailedScheduling","object_kind":"Pod","object_name":"catalog-api-7d4d7f95c6-7l8wk","count":6,"message":"0/2 nodes are available: 1 node(s) had disk pressure, 1 node(s) were unschedulable","time":"2026-12-13T10:40:00Z"},{"namespace":"default","type":"Warning","reason":"NodeNotReady","object_kind":"Node","object_name":"node-us-worker-02","count":1,"message":"Node condition Ready changed to False: KubeletNotReady","time":"2026-12-13T10:32:00Z"}],
    "demo-edge":[{"namespace":"platform","type":"Warning","reason":"APITimeout","object_kind":"Cluster","object_name":"edge-north","count":3,"message":"Демо-инцидент: соединение с API не установлено","time":"2026-12-13T10:33:00Z"}]
}
DEMO_LOGS = "2026-12-13T10:41:58Z INFO server listening on :8080\n2026-12-13T10:41:58Z INFO health check passed\n2026-12-13T10:42:01Z INFO request_id=7fb2 route=/api/catalog status=200 duration_ms=18\n2026-12-13T10:42:03Z INFO request_id=7fb3 route=/api/cart status=200 duration_ms=24\n"
DEMO_FEDERATED_APPS = [{
    "id":"demo-fed-storefront","name":"storefront","namespace":"commerce","image":"nginx:1.27",
    "port":80,"total_replicas":4,"selector":{"environment":"staging"},"cpu_per_replica":0.25,
    "memory_gib_per_replica":0.25,"require_ready":True,"strategy":"capacity",
    "unplaced_replicas":0,"status":"partial","created_at":"2026-12-13T10:20:00+00:00",
    "updated_at":"2026-12-13T10:42:00+00:00","targets":[
        {"cluster_id":"demo-us","cluster_name":"staging-us-east","context":"demo://staging-us-east",
         "desired_replicas":2,"ready_replicas":2,"status":"ready","message":"2/2 реплики готовы"},
        {"cluster_id":"demo-edge","cluster_name":"edge-north","context":"demo://edge-north",
         "desired_replicas":2,"ready_replicas":0,"status":"unreachable","message":"Демо-инцидент: API недоступен"}]
}]


def build_demo_summary(clusters):
    return {"clusters":len(clusters),"online":sum(c["status"]=="online" for c in clusters),
            "degraded":sum(c["status"]=="degraded" for c in clusters),"nodes":sum(c["node_count"] for c in clusters),
            "ready_nodes":sum(c["ready_nodes"] for c in clusters),"unreachable":sum(not c["connected"] for c in clusters),
            "cpu_capacity_cores":round(sum(c["cpu_capacity_cores"] for c in clusters),2),
            "memory_capacity_bytes":sum(c["memory_capacity_bytes"] for c in clusters)}


