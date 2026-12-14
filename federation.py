"""Deterministic placement and manifest construction for federated applications."""
from __future__ import annotations

import math
import re

LABEL_KEY = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?$")


def validate_labels(labels):
    if not isinstance(labels, dict) or len(labels) > 20:
        raise ValueError("Метки должны быть объектом максимум из 20 пар")
    result = {}
    for key, value in labels.items():
        if not isinstance(key, str) or not LABEL_KEY.fullmatch(key):
            raise ValueError(f"Некорректный ключ метки: {key}")
        if not isinstance(value, str) or len(value) > 63 or not value:
            raise ValueError(f"Значение метки {key} должно быть непустой строкой до 63 символов")
        result[key] = value
    return result


def _capacity_slots(cluster, cpu_per_replica, memory_gib_per_replica, total):
    cpu = float(cluster.get("cpu_capacity_cores") or 0)
    memory_gib = float(cluster.get("memory_capacity_bytes") or 0) / 1024**3
    limits = [total]
    if cpu_per_replica > 0:
        limits.append(math.floor(cpu / cpu_per_replica))
    if memory_gib_per_replica > 0:
        limits.append(math.floor(memory_gib / memory_gib_per_replica))
    return max(0, min(limits))


def select_and_place(clusters, selector, total_replicas, cpu_per_replica=0,
                     memory_gib_per_replica=0, require_ready=True, strategy="capacity"):
    """Filter by metadata/readiness/capacity then distribute whole replicas."""
    selector = validate_labels(selector)
    if strategy not in {"capacity", "even"}:
        raise ValueError("Стратегия распределения должна быть capacity или even")
    if type(total_replicas) is not int or not 1 <= total_replicas <= 100:
        raise ValueError("Общее число реплик должно быть от 1 до 100")
    if cpu_per_replica < 0 or memory_gib_per_replica < 0:
        raise ValueError("Ресурсные требования не могут быть отрицательными")
    eligible = []
    for cluster in clusters:
        labels = cluster.get("labels", {})
        if any(labels.get(key) != value for key, value in selector.items()):
            continue
        if not cluster.get("connected", cluster.get("status") == "online"):
            continue
        if require_ready and (not cluster.get("node_count") or cluster.get("ready_nodes") != cluster.get("node_count")):
            continue
        slots = _capacity_slots(cluster, cpu_per_replica, memory_gib_per_replica, total_replicas)
        if slots:
            eligible.append({"cluster_id":cluster["id"],"cluster_name":cluster["name"],
                             "capacity_slots":slots,"cpu_capacity_cores":float(cluster.get("cpu_capacity_cores") or 0),
                             "memory_capacity_gib":float(cluster.get("memory_capacity_bytes") or 0)/1024**3})
    for target in eligible:
        target["desired_replicas"] = 0
    remaining = total_replicas
    while remaining and eligible:
        available = [target for target in eligible if target["desired_replicas"] < target["capacity_slots"]]
        if not available:
            break
        if strategy == "even":
            available.sort(key=lambda t:(t["desired_replicas"], t["cluster_name"].casefold()))
            available[0]["desired_replicas"] += 1
            remaining -= 1
            continue
        weights = [max(target["cpu_capacity_cores"], 1e-9) for target in available]
        weight_sum = sum(weights)
        shares = [remaining * weight / weight_sum for weight in weights]
        assigned = 0
        for target, share in zip(available, shares):
            amount = min(target["capacity_slots"]-target["desired_replicas"], math.floor(share))
            target["desired_replicas"] += amount
            assigned += amount
        remaining -= assigned
        if remaining:
            order = sorted(zip(available, shares), key=lambda pair:(-(pair[1]-math.floor(pair[1])), pair[0]["cluster_name"].casefold()))
            for target, _ in order:
                if not remaining: break
                if target["desired_replicas"] < target["capacity_slots"]:
                    target["desired_replicas"] += 1
                    remaining -= 1
    return eligible, remaining


def build_resources(app_id, name, namespace, image, replicas, port=None,
                    cpu_per_replica=0, memory_gib_per_replica=0):
    labels={"app.kubernetes.io/name":name,"app.kubernetes.io/managed-by":"kubefederator",
            "kubefederator.io/federated-app":app_id}
    container={"name":name,"image":image,"imagePullPolicy":"IfNotPresent"}
    requests={}
    if cpu_per_replica>0:
        requests["cpu"]=f"{round(cpu_per_replica*1000)}m"
    if memory_gib_per_replica>0:
        requests["memory"]=f"{round(memory_gib_per_replica*1024)}Mi"
    if requests:
        container["resources"]={"requests":requests}
    if port is not None:
        container["ports"]=[{"name":"http","containerPort":port,"protocol":"TCP"}]
    resources=[]
    if namespace!="default":
        resources.append({"apiVersion":"v1","kind":"Namespace","metadata":{"name":namespace}})
    resources.append({"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":name,"namespace":namespace,"labels":labels},
        "spec":{"replicas":replicas,"selector":{"matchLabels":{"kubefederator.io/federated-app":app_id}},
        "template":{"metadata":{"labels":labels},"spec":{"containers":[container]}}}})
    if port is not None:
        resources.append({"apiVersion":"v1","kind":"Service","metadata":{"name":name,"namespace":namespace,"labels":labels},
            "spec":{"type":"ClusterIP","selector":{"kubefederator.io/federated-app":app_id},
                    "ports":[{"name":"http","port":port,"targetPort":port,"protocol":"TCP"}]}})
    return resources
