import json
import threading
import unittest
from http.server import ThreadingHTTPServer
from urllib.error import HTTPError
from http.cookiejar import CookieJar
from urllib.request import HTTPCookieProcessor, Request, build_opener

import app
from provider import KubernetesProvider


class CoreTests(unittest.TestCase):
    def test_cpu_quantities(self):
        cases = {"500m": 0.5, "250000000n": 0.25, "250000u": 0.25,
                 "2": 2, "invalid": 0}
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(KubernetesProvider.quantity_cpu(value), expected)

    def test_memory_quantities(self):
        cases = {"1Ki": 1024, "2Mi": 2 * 1024**2, "2Gi": 2 * 1024**3,
                 "500K": 500_000, "500M": 500_000_000, "invalid": 0}
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(KubernetesProvider.quantity_memory(value), expected)

    def test_resource_name_validators_reject_edge_cases(self):
        self.assertTrue(app.DNS_NAME.fullmatch("web-1"))
        self.assertTrue(app.DNS_NAME.fullmatch("a" * 40))
        self.assertFalse(app.DNS_NAME.fullmatch(""))
        self.assertFalse(app.DNS_NAME.fullmatch("-bad"))
        self.assertFalse(app.DNS_NAME.fullmatch("a" * 41))
        self.assertTrue(app.K8S_NAME.fullmatch("a" * 63))
        self.assertFalse(app.K8S_NAME.fullmatch("a" * 64))
        self.assertEqual(app.validate_image_name("nginx:1.27"),"nginx:1.27")
        for value in ("", "../etc", "/etc/passwd", "..", "x"*254):
            with self.subTest(image=value):
                with self.assertRaises(ValueError):
                    app.validate_image_name(value)

    def test_namespace_uses_dns_subdomain_limit(self):
        self.assertEqual(app.validate_namespace("a" * 63), "a" * 63)
        with self.assertRaises(ValueError):
            app.validate_namespace("a" * 64)

    def test_idempotency_registry_reuses_operation_and_rejects_reuse(self):
        app.REGISTRY.clear()
        calls=[]
        create=lambda: calls.append("created") or ["op-test"]
        first,repeated=app.schedule_idempotent([("test-key","sig-a")],create)
        second,was_repeated=app.schedule_idempotent([("test-key","sig-a")],create)
        self.assertEqual(first,second)
        self.assertFalse(repeated)
        self.assertTrue(was_repeated)
        self.assertEqual(calls,["created"])
        with self.assertRaises(app.IdempotencyConflict):
            app.schedule_idempotent([("test-key","sig-b")],create)
        app.REGISTRY.clear()

    def test_idempotency_entry_expires_after_ttl(self):
        app.REGISTRY.clear()
        calls=[]
        create=lambda: calls.append("created") or [f"op-{len(calls)}"]
        app.schedule_idempotent([("ttl-key","same-signature")],create,ttl=0)
        ids,repeated=app.schedule_idempotent([("ttl-key","same-signature")],create,ttl=90)
        self.assertEqual(ids,["op-2"])
        self.assertFalse(repeated)
        self.assertEqual(len(calls),2)
        app.REGISTRY.clear()

    def test_audit_is_single_terminal_record(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        from store import Store
        with TemporaryDirectory() as directory:
            store = Store(Path(directory) / "test.sqlite3")
            store.initialize()
            store.audit(None, "test", "done", "succeeded")
            rows = store.list_operations()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["status"], "succeeded")
            self.assertIsNotNone(rows[0]["finished_at"])


class DemoApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"
        cls.opener = build_opener(HTTPCookieProcessor(CookieJar()))
        login = Request(cls.base + "/api/login", data=json.dumps({
            "username": "admin", "password": app.ADMIN_PASSWORD
        }).encode(), headers={"Content-Type": "application/json"}, method="POST")
        with cls.opener.open(login) as response:
            if response.status != 200:
                raise RuntimeError("Test admin login failed")

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=2)

    def open(self, request):
        return self.opener.open(request)

    def test_demo_overview_is_synthetic(self):
        with self.open(self.base + "/api/overview?mode=demo") as response:
            payload = json.load(response)
        self.assertEqual(payload["mode"], "demo")
        self.assertEqual(len(payload["clusters"]), 3)
        self.assertTrue(all(cluster["id"].startswith("demo-") for cluster in payload["clusters"]))

    def test_demo_mode_is_detected_with_other_query_parameters(self):
        with self.open(self.base + "/api/overview?source=review&mode=demo&refresh=1") as response:
            payload = json.load(response)
        self.assertEqual(payload["mode"], "demo")
        self.assertTrue(all(cluster["id"].startswith("demo-") for cluster in payload["clusters"]))

    def test_demo_nodes_route_returns_synthetic_node_inventory(self):
        with self.open(self.base + "/api/clusters/demo-eu?mode=demo") as response:
            payload = json.load(response)
        self.assertEqual(payload["node_count"], 3)
        self.assertEqual(len(payload["nodes"]), 3)
        self.assertTrue(all(node["ready"] for node in payload["nodes"]))

    def test_demo_unknown_cluster_detail_stays_not_found(self):
        with self.assertRaises(HTTPError) as error:
            self.open(self.base + "/api/clusters/not-a-demo-cluster?mode=demo")
        self.assertEqual(error.exception.code, 404)

    def test_viewer_can_read_demo_but_cannot_mutate(self):
        viewer=build_opener(HTTPCookieProcessor(CookieJar()))
        login=Request(self.base+"/api/login",data=json.dumps({
            "username":"observer","password":app.VIEWER_PASSWORD
        }).encode(),headers={"Content-Type":"application/json"},method="POST")
        with viewer.open(login) as response:
            self.assertEqual(json.load(response)["role"],"viewer")
        with viewer.open(self.base+"/api/overview?mode=demo") as response:
            self.assertEqual(json.load(response)["mode"],"demo")
        mutation=Request(self.base+"/api/federations",data=b"{}",
            headers={"Content-Type":"application/json"},method="POST")
        with self.assertRaises(HTTPError) as error:
            viewer.open(mutation)
        self.assertEqual(error.exception.code,403)

    def test_production_mutations_are_blocked_server_side(self):
        from unittest.mock import patch
        class FakeStore:
            def get_cluster(self, cluster_id):
                return {"id":cluster_id,"name":"prod","context":"prod-context",
                        "environment":"production","provider":"kubeconfig"}
        request = Request(self.base + "/api/clusters/kf-prod/operations",
                          data=json.dumps({"action":"scale","data":{}}).encode(),
                          headers={"Content-Type":"application/json"}, method="POST")
        with patch.object(app, "STORE", FakeStore()), patch.object(app, "ALLOW_PRODUCTION_MUTATIONS", False):
            with self.assertRaises(HTTPError) as error:
                self.open(request)
        self.assertEqual(error.exception.code, 423)

    def test_queued_operation_can_be_cancelled(self):
        from concurrent.futures import Future
        from unittest.mock import patch
        class FakeStore:
            updated=None
            def get_operation(self, operation_id):
                return {"id":operation_id,"status":"queued"}
            def update_operation(self, operation_id, status, message):
                self.updated=(operation_id,status,message)
        fake=FakeStore()
        future=Future()
        with patch.object(app,"STORE",fake), patch.dict(app.FUTURES,{"op-queued":future}):
            request=Request(self.base+"/api/operations/op-queued/cancel",data=b"{}",
                            headers={"Content-Type":"application/json"},method="POST")
            with self.open(request) as response:
                self.assertEqual(response.status,200)
        self.assertEqual(fake.updated[1],"failed")
        self.assertIn("Отменено",fake.updated[2])

    def test_federated_api_creates_one_object_and_resyncs_targets(self):
        import time
        from tempfile import TemporaryDirectory
        from pathlib import Path
        from store import Store
        from unittest.mock import patch
        class FakeKube:
            applied=[]
            def federation_snapshot(self,registrations):
                return [{**c,"connected":True,"status":"online","node_count":2,"ready_nodes":2,
                         "cpu_capacity_cores":8,"memory_capacity_bytes":8*1024**3} for c in registrations]
            def apply_resources(self,context,resources):
                self.applied.append((context,resources));return "applied"
            def workloads(self,context):
                deployments=[]
                for applied_context,resources in self.applied:
                    if applied_context!=context:continue
                    for resource in resources:
                        if resource["kind"]=="Deployment":
                            replicas=resource["spec"]["replicas"]
                            deployments.append({"name":resource["metadata"]["name"],
                                "namespace":resource["metadata"]["namespace"],"replicas":replicas,
                                "ready":replicas,"available":replicas})
                return {"deployments":deployments,"pods":[],"summary":{"deployments":len(deployments),"pods":0,"unhealthy_pods":0,"pod_phases":{}}}
        with TemporaryDirectory() as directory:
            store=Store(Path(directory)/"test.sqlite3");store.initialize()
            store.register_cluster("staging-a","ctx-a","west","staging","kind",{"zone":"west"})
            kube=FakeKube()
            payload={"name":"web","namespace":"apps","image":"nginx:1.27","total_replicas":4,
                     "port":80,"cpu_per_replica":.25,"memory_gib_per_replica":.5,
                     "selector":{"environment":"staging","zone":"west"},"strategy":"capacity","require_ready":True}
            request=Request(self.base+"/api/federations",data=json.dumps(payload).encode(),
                headers={"Content-Type":"application/json","Idempotency-Key":"fed-api-test"},method="POST")
            with patch.object(app,"STORE",store),patch.object(app,"KUBE",kube),patch.object(app,"ALLOW_PRODUCTION_MUTATIONS",False):
                with self.open(request) as response: created=json.load(response)
                self.assertEqual(created["unplaced_replicas"],0)
                for _ in range(20):
                    with self.open(self.base+"/api/federations?mode=live") as response: rows=json.load(response)
                    if rows and rows[0]["status"]=="ready":break
                    time.sleep(.05)
                self.assertEqual(rows[0]["status"],"ready")
                self.assertEqual(rows[0]["targets"][0]["desired_replicas"],4)
                self.assertEqual(len(kube.applied),1)
                retry=Request(self.base+"/api/federations",data=json.dumps(payload).encode(),
                    headers={"Content-Type":"application/json","Idempotency-Key":"fed-api-test"},method="POST")
                with self.open(retry) as response: duplicate=json.load(response)
                self.assertEqual(duplicate["id"],created["id"])
                self.assertEqual(len(store.list_federated_apps()),1)
                sync=Request(self.base+f"/api/federations/{created['id']}/sync",data=b"{}",
                    headers={"Content-Type":"application/json","Idempotency-Key":"sync-test-1"},method="POST")
                with self.open(sync) as response:
                    self.assertEqual(response.status,202)
                    sync_result=json.load(response)
                operations_after_sync=len(store.list_operations())
                repeated_sync=Request(self.base+f"/api/federations/{created['id']}/sync",data=b"{}",
                    headers={"Content-Type":"application/json","Idempotency-Key":"sync-test-1"},method="POST")
                with self.open(repeated_sync) as response:
                    repeated_result=json.load(response)
                self.assertEqual(repeated_result["operation_ids"],sync_result["operation_ids"])
                self.assertEqual(len(store.list_operations()),operations_after_sync)
                for _ in range(40):
                    operations=[store.get_operation(op_id) for op_id in sync_result["operation_ids"]]
                    if all(item and item["status"] in {"succeeded","failed"} for item in operations):break
                    time.sleep(.05)

    def test_demo_mutations_are_rejected(self):
        request = Request(self.base + "/api/federation/deployments?mode=demo&source=ui",
                          data=b"{}", headers={"Content-Type": "application/json"}, method="POST")
        with self.assertRaises(HTTPError) as error:
            self.open(request)
        self.assertEqual(error.exception.code, 409)

    def test_demo_mode_cannot_fall_through_to_live_cluster(self):
        with self.assertRaises(HTTPError) as error:
            self.open(self.base + "/api/clusters/kf-example/workloads?mode=demo")
        self.assertEqual(error.exception.code, 404)


if __name__ == "__main__":
    unittest.main()
