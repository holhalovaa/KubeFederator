"""Safe subprocess adapters for kubectl and kind; arguments are never shell-interpolated."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, InvalidOperation


class CommandFailure(RuntimeError):
    pass


class CommandProvider:
    @staticmethod
    def locate(name, override):
        configured = os.environ.get(override)
        if configured and os.path.isfile(configured):
            return configured
        return shutil.which(name)

    @staticmethod
    def execute(executable, *args, timeout=20, input_text=None):
        if not executable:
            raise CommandFailure("Не найдена необходимая команда в PATH")
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        try:
            options={"capture_output":True,"text":True,"encoding":"utf-8","errors":"replace","timeout":timeout,"creationflags":flags}
            if input_text is None: options["stdin"]=subprocess.DEVNULL
            else: options["input"]=input_text
            process = subprocess.run([executable, *map(str, args)], **options)
        except subprocess.TimeoutExpired as exc:
            raise CommandFailure(f"Команда не завершилась за {timeout} с") from exc
        except OSError as exc:
            raise CommandFailure(f"Не удалось запустить системную команду: {exc}") from exc
        if process.returncode:
            detail = (process.stderr or process.stdout or "Команда завершилась с ошибкой").strip()
            raise CommandFailure(detail[-2400:])
        return process.stdout.strip()


class KubernetesProvider(CommandProvider):
    def __init__(self):
        self.binary = self.locate("kubectl", "KUBECTL_PATH")

    def available(self):
        return bool(self.binary)

    def run(self, context, *args, timeout=20):
        if not context:
            raise CommandFailure("Не выбран Kubernetes-контекст")
        return self.execute(self.binary, "--context", context, *args, timeout=timeout)

    def contexts(self):
        if not self.binary:
            return []
        try:
            raw = self.execute(self.binary, "config", "get-contexts", "-o", "name", timeout=8)
        except CommandFailure:
            return []
        return [line.strip() for line in raw.splitlines() if line.strip()]

    def apply_resources(self, context, resources):
        manifest=json.dumps({"apiVersion":"v1","kind":"List","items":resources},ensure_ascii=False)
        return self.execute(self.binary,"--context",context,"apply","-f","-",timeout=90,input_text=manifest)

    @staticmethod
    def quantity_cpu(value):
        text = str(value)
        try:
            if text.endswith("n"): return Decimal(text[:-1]) / Decimal(1_000_000_000)
            if text.endswith("u"): return Decimal(text[:-1]) / Decimal(1_000_000)
            if text.endswith("m"): return Decimal(text[:-1]) / 1000
            return Decimal(text)
        except InvalidOperation:
            return Decimal(0)

    @staticmethod
    def quantity_memory(value):
        text = str(value)
        units = {"Ki":1024,"Mi":1024**2,"Gi":1024**3,"Ti":1024**4,"K":1000,"M":1000**2,"G":1000**3,"T":1000**4}
        for suffix, multiplier in units.items():
            if text.endswith(suffix):
                try: return Decimal(text[:-len(suffix)]) * multiplier
                except InvalidOperation: return Decimal(0)
        try: return Decimal(text)
        except InvalidOperation: return Decimal(0)

    def inspect_cluster(self, context):
        payload = json.loads(self.run(context, "get", "nodes", "-o", "json", timeout=18))
        nodes = []
        for item in payload.get("items", []):
            meta, status, spec = item.get("metadata", {}), item.get("status", {}), item.get("spec", {})
            conditions = status.get("conditions", [])
            ready = next((condition.get("status") == "True" for condition in conditions if condition.get("type") == "Ready"), False)
            issues = []
            pressure_types = {"MemoryPressure", "DiskPressure", "PIDPressure", "NetworkUnavailable"}
            for condition in conditions:
                condition_type = condition.get("type")
                condition_status = condition.get("status")
                unhealthy = (condition_type == "Ready" and condition_status != "True") or \
                    (condition_type in pressure_types and condition_status == "True") or condition_status == "Unknown"
                if unhealthy:
                    issues.append({"type":condition_type,"status":condition_status,"reason":condition.get("reason")})
            labels = meta.get("labels", {})
            roles = [key.rsplit("/",1)[-1] for key in labels if key.startswith("node-role.kubernetes.io/")]
            nodes.append({"name":meta.get("name"), "role":", ".join(roles) or "worker", "ready":ready,
                "version":status.get("nodeInfo",{}).get("kubeletVersion","—"), "created_at":meta.get("creationTimestamp"),
                "unschedulable":spec.get("unschedulable",False), "cpu_capacity":status.get("capacity",{}).get("cpu","—"),
                "memory_capacity":status.get("capacity",{}).get("memory","—"),
                "conditions":issues})
        ready_count = sum(node["ready"] for node in nodes)
        capacity_cpu=sum((self.quantity_cpu((item.get("status",{}).get("allocatable") or item.get("status",{}).get("capacity",{})).get("cpu",0)) for item in payload.get("items",[])),Decimal(0))
        capacity_memory=sum((self.quantity_memory((item.get("status",{}).get("allocatable") or item.get("status",{}).get("capacity",{})).get("memory",0)) for item in payload.get("items",[])),Decimal(0))
        return {"context":context,"nodes":nodes,"node_count":len(nodes),"ready_nodes":ready_count,
            "status":"online" if nodes and ready_count==len(nodes) else ("degraded" if nodes else "offline"),
            "version":next((node["version"] for node in nodes if node["version"]!="—"),"—"),
            "cpu_capacity_cores":float(capacity_cpu),"memory_capacity_bytes":int(capacity_memory),
            "message":f"Получены данные Kubernetes API: {ready_count}/{len(nodes)} узлов готовы"}

    def workloads(self, context):
        deployments = json.loads(self.run(context,"get","deployments","-A","-o","json",timeout=20)).get("items",[])
        pods = json.loads(self.run(context,"get","pods","-A","-o","json",timeout=20)).get("items",[])
        result=[]
        for deployment in deployments:
            meta=deployment.get("metadata",{}); spec=deployment.get("spec",{}); status=deployment.get("status",{})
            template=spec.get("template",{}).get("spec",{})
            result.append({"name":meta.get("name"),"namespace":meta.get("namespace"),"replicas":spec.get("replicas",1),
                "ready":status.get("readyReplicas",0),"available":status.get("availableReplicas",0),
                "images":[container.get("image") for container in template.get("containers",[])],
                "created_at":meta.get("creationTimestamp"),"kind":"Deployment",
                "strategy":spec.get("strategy",{}).get("type","RollingUpdate"),
                "conditions":[{"type":c.get("type"),"status":c.get("status"),"reason":c.get("reason"),"message":c.get("message","")[:500]} for c in status.get("conditions",[]) if c.get("status")!="True"]})
        pod_rows=[]
        for pod in pods:
            meta=pod.get("metadata",{}); status=pod.get("status",{}); spec=pod.get("spec",{})
            containers=status.get("containerStatuses",[])
            pod_rows.append({"name":meta.get("name"),"namespace":meta.get("namespace"),"phase":status.get("phase","Unknown"),
                "node":spec.get("nodeName","—"),"restarts":sum(c.get("restartCount",0) for c in containers),
                "reason":next((c.get("state",{}).get("waiting",{}).get("reason") for c in containers if c.get("state",{}).get("waiting")),"")})
        by_phase={}
        for pod in pod_rows: by_phase[pod["phase"]]=by_phase.get(pod["phase"],0)+1
        return {"deployments":result,"pods":pod_rows,"summary":{"deployments":len(result),"pods":len(pod_rows),
            "unhealthy_pods":sum(pod["phase"] not in ("Running","Succeeded") for pod in pod_rows),"pod_phases":by_phase}}

    def events(self, context, limit=80):
        items=json.loads(self.run(context,"get","events","-A","--sort-by=.metadata.creationTimestamp","-o","json",timeout=20)).get("items",[])
        rows=[]
        for item in items:
            meta=item.get("metadata",{}); involved=item.get("involvedObject",{})
            rows.append({"namespace":meta.get("namespace","default"),"type":item.get("type","Normal"),
                "reason":item.get("reason","—"),"object_kind":involved.get("kind","Object"),
                "object_name":involved.get("name","—"),"count":item.get("count",1),
                "message":item.get("message","")[:1000],
                "time":item.get("eventTime") or item.get("lastTimestamp") or meta.get("creationTimestamp")})
        rows.sort(key=lambda row:row.get("time") or "",reverse=True)
        return rows[:max(1,min(int(limit),200))]

    def pod_logs(self, context, namespace, pod, tail=100):
        return self.run(context,"-n",namespace,"logs",pod,"--all-containers=true",f"--tail={tail}","--limit-bytes=262144",timeout=30)

    def federation_snapshot(self, registrations):
        def one(cluster):
            try:
                live=self.inspect_cluster(cluster["context"])
                return {**cluster,**live,"connected":True,"error":None}
            except CommandFailure as exc:
                return {**cluster,"status":"unreachable","version":"—","node_count":0,"ready_nodes":0,
                    "nodes":[],"connected":False,"error":str(exc)}
        if not registrations:
            return []
        with ThreadPoolExecutor(max_workers=min(6,len(registrations))) as pool:
            return list(pool.map(one,registrations))

    @staticmethod
    def summary(clusters):
        return {"clusters":len(clusters),"online":sum(c.get("status")=="online" for c in clusters),
            "degraded":sum(c.get("status")=="degraded" for c in clusters),"nodes":sum(c.get("node_count",0) for c in clusters),
            "ready_nodes":sum(c.get("ready_nodes",0) for c in clusters),"unreachable":sum(not c.get("connected",False) for c in clusters),
            "cpu_capacity_cores":round(sum(c.get("cpu_capacity_cores",0) for c in clusters),2),
            "memory_capacity_bytes":sum(c.get("memory_capacity_bytes",0) for c in clusters)}


class KindProvider(CommandProvider):
    def __init__(self):
        self.binary=self.locate("kind","KIND_PATH") or self._winget_fallback()
        self.docker=self.locate("docker","DOCKER_PATH")
        self._docker_check=(0.0,False)

    @staticmethod
    def _winget_fallback():
        """Find the standard per-user WinGet package location on Windows."""
        local_app_data=os.environ.get("LOCALAPPDATA")
        if not local_app_data:
            return None
        package_root=os.path.join(local_app_data,"Microsoft","WinGet","Packages")
        try:
            candidates=[]
            for entry in os.scandir(package_root):
                if entry.is_dir() and entry.name.lower().startswith("kubernetes.kind_"):
                    candidate=os.path.join(entry.path,"kind.exe")
                    if os.path.isfile(candidate): candidates.append(candidate)
            return candidates[-1] if candidates else None
        except OSError:
            return None

    def available(self):
        return bool(self.binary)

    def docker_available(self):
        if not self.docker: return False
        now=time.monotonic()
        if now-self._docker_check[0]<8:return self._docker_check[1]
        try:
            self.execute(self.docker,"info","--format","{{.ServerVersion}}",timeout=5)
            result=True
        except CommandFailure:
            result=False
        self._docker_check=(now,result)
        return result

    def create(self,name,workers):
        config="apiVersion: kind.x-k8s.io/v1alpha4\nkind: Cluster\nnodes:\n- role: control-plane\n"+"".join("- role: worker\n" for _ in range(workers))
        with tempfile.NamedTemporaryFile("w",encoding="utf-8",suffix=".yaml",delete=False) as f:
            f.write(config); path=f.name
        try:
            self.execute(self.binary,"create","cluster","--name",name,"--config",path,timeout=600)
        finally:
            try:os.unlink(path)
            except OSError:pass
        return f"Локальный кластер {name} создан с {workers} worker-узлами"

    def delete(self,name):
        self.execute(self.binary,"delete","cluster","--name",name,timeout=180)
        return f"Локальный кластер {name} удален"
