"""SQLite persistence for cluster registrations and an auditable operation queue."""
from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Store:
    def __init__(self, path: Path):
        self.path = path

    @contextmanager
    def connect(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA busy_timeout=10000")
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def initialize(self):
        with self.connect() as db:
            db.executescript("""
            CREATE TABLE IF NOT EXISTS clusters (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, context TEXT NOT NULL UNIQUE,
                region TEXT NOT NULL, environment TEXT NOT NULL,
                provider TEXT NOT NULL CHECK(provider IN ('kubeconfig','kind')),
                created_at TEXT NOT NULL, labels_json TEXT NOT NULL DEFAULT '{}'
            );
            CREATE TABLE IF NOT EXISTS operations (
                id TEXT PRIMARY KEY, cluster_id TEXT REFERENCES clusters(id) ON DELETE SET NULL,
                cluster_name TEXT NOT NULL, action TEXT NOT NULL, details TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('queued','running','succeeded','failed')),
                message TEXT NOT NULL, created_at TEXT NOT NULL, finished_at TEXT
            );
            CREATE INDEX IF NOT EXISTS ix_operations_created ON operations(created_at DESC);
            CREATE INDEX IF NOT EXISTS ix_operations_cluster ON operations(cluster_id,created_at DESC);
            CREATE TABLE IF NOT EXISTS federated_apps (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, namespace TEXT NOT NULL,
                image TEXT NOT NULL, port INTEGER, total_replicas INTEGER NOT NULL,
                selector_json TEXT NOT NULL, cpu_per_replica REAL NOT NULL,
                memory_gib_per_replica REAL NOT NULL, require_ready INTEGER NOT NULL,
                strategy TEXT NOT NULL, unplaced_replicas INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'planned',
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                UNIQUE(name, namespace)
            );
            CREATE TABLE IF NOT EXISTS federated_targets (
                app_id TEXT NOT NULL REFERENCES federated_apps(id) ON DELETE CASCADE,
                cluster_id TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
                desired_replicas INTEGER NOT NULL, ready_replicas INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'planned', message TEXT NOT NULL DEFAULT '',
                last_synced TEXT,
                PRIMARY KEY(app_id, cluster_id)
            );
            CREATE INDEX IF NOT EXISTS ix_federated_targets_cluster ON federated_targets(cluster_id);
            """)
            columns={row["name"] for row in db.execute("PRAGMA table_info(clusters)")}
            if "labels_json" not in columns:
                db.execute("ALTER TABLE clusters ADD COLUMN labels_json TEXT NOT NULL DEFAULT '{}'")
            db.execute("UPDATE operations SET status='failed',message='Прервано: приложение завершилось до окончания операции',finished_at=? WHERE status IN ('queued','running')",(now(),))

    def register_cluster(self, name, context, region, environment, provider, labels=None):
        cid = "kf-" + uuid.uuid4().hex[:12]
        with self.connect() as db:
            effective={"environment":environment,"provider":provider,**(labels or {})}
            if region and len(region)<=63:
                effective["region"]=region
            db.execute("INSERT INTO clusters(id,name,context,region,environment,provider,created_at,labels_json) VALUES(?,?,?,?,?,?,?,?)",
                       (cid, name, context, region, environment, provider, now(), json.dumps(effective,ensure_ascii=False,sort_keys=True)))
        return cid

    def list_clusters(self):
        with self.connect() as db:
            clusters=[self._cluster_dict(r) for r in db.execute("SELECT * FROM clusters ORDER BY name COLLATE NOCASE")]
        # Backfill built-in selector labels for registrations created by older versions.
        for cluster in clusters:
            labels=cluster.get("labels",{})
            defaults={"environment":cluster["environment"],"provider":cluster["provider"]}
            if cluster["region"] and len(cluster["region"])<=63:defaults["region"]=cluster["region"]
            if any(labels.get(key)!=value for key,value in defaults.items()):
                labels={**defaults,**labels}
                with self.connect() as db:
                    db.execute("UPDATE clusters SET labels_json=? WHERE id=?",(json.dumps(labels,ensure_ascii=False,sort_keys=True),cluster["id"]))
                cluster["labels"]=labels
        return clusters

    def get_cluster(self, cid):
        with self.connect() as db:
            row = db.execute("SELECT * FROM clusters WHERE id=?", (cid,)).fetchone()
            return self._cluster_dict(row) if row else None

    @staticmethod
    def _cluster_dict(row):
        if not row:
            return None
        result=dict(row)
        try: result["labels"]=json.loads(result.pop("labels_json","{}"))
        except (ValueError,TypeError): result["labels"]={}
        return result

    def update_cluster_labels(self, cid, labels):
        with self.connect() as db:
            row=db.execute("SELECT environment,provider,region FROM clusters WHERE id=?",(cid,)).fetchone()
            if not row: return False
            defaults={"environment":row["environment"],"provider":row["provider"]}
            if row["region"] and len(row["region"])<=63: defaults["region"]=row["region"]
            defaults.update(labels)
            db.execute("UPDATE clusters SET labels_json=? WHERE id=?",(json.dumps(defaults,ensure_ascii=False,sort_keys=True),cid))
            return True

    def create_federated_app(self, app, targets):
        app_id="fed-"+uuid.uuid4().hex[:12]
        timestamp=now()
        with self.connect() as db:
            db.execute("""INSERT INTO federated_apps
                (id,name,namespace,image,port,total_replicas,selector_json,cpu_per_replica,
                 memory_gib_per_replica,require_ready,strategy,unplaced_replicas,status,created_at,updated_at)
                 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (app_id,app["name"],app["namespace"],app["image"],app.get("port"),app["total_replicas"],
                 json.dumps(app["selector"],ensure_ascii=False,sort_keys=True),app["cpu_per_replica"],
                 app["memory_gib_per_replica"],int(app["require_ready"]),app["strategy"],app["unplaced_replicas"],
                 "planned",timestamp,timestamp))
            db.executemany("""INSERT INTO federated_targets(app_id,cluster_id,desired_replicas,status,message)
                VALUES(?,?,?,?,?)""",[(app_id,target["cluster_id"],target["desired_replicas"],
                "planned" if target["desired_replicas"] else "skipped",
                "" if target["desired_replicas"] else "Реплики размещены в других кластерах") for target in targets])
        return app_id

    def list_federated_apps(self):
        with self.connect() as db:
            rows=db.execute("SELECT * FROM federated_apps ORDER BY created_at DESC").fetchall()
            return [self._federated_dict(row) for row in rows]

    def get_federated_app(self, app_id):
        with self.connect() as db:
            row=db.execute("SELECT * FROM federated_apps WHERE id=?",(app_id,)).fetchone()
            if not row:return None
            app=self._federated_dict(row)
            app["targets"]=[dict(target) for target in db.execute("""SELECT t.*,c.name AS cluster_name,c.context
                FROM federated_targets t JOIN clusters c ON c.id=t.cluster_id WHERE t.app_id=? ORDER BY c.name""",(app_id,))]
            return app

    @staticmethod
    def _federated_dict(row):
        result=dict(row)
        result["selector"]=json.loads(result.pop("selector_json"))
        result["require_ready"]=bool(result["require_ready"])
        return result

    def update_federated_target(self, app_id, cluster_id, status, message, ready_replicas=None):
        timestamp=now()
        with self.connect() as db:
            if ready_replicas is None:
                db.execute("""UPDATE federated_targets SET status=?,message=?,last_synced=?
                    WHERE app_id=? AND cluster_id=?""",(status,message[:3000],timestamp,app_id,cluster_id))
            else:
                db.execute("""UPDATE federated_targets SET status=?,message=?,ready_replicas=?,last_synced=?
                    WHERE app_id=? AND cluster_id=?""",(status,message[:3000],ready_replicas,timestamp,app_id,cluster_id))
            db.execute("UPDATE federated_apps SET updated_at=? WHERE id=?",(timestamp,app_id))

    def update_federated_status(self, app_id, status):
        with self.connect() as db:
            db.execute("UPDATE federated_apps SET status=?,updated_at=? WHERE id=?",(status,now(),app_id))

    def set_federated_unplaced(self, app_id, count):
        with self.connect() as db:
            db.execute("UPDATE federated_apps SET unplaced_replicas=?,updated_at=? WHERE id=?",(count,now(),app_id))

    def remove_cluster(self, cid):
        with self.connect() as db:
            db.execute("DELETE FROM clusters WHERE id=?", (cid,))

    def create_operation(self, cid, action, details):
        cluster = self.get_cluster(cid) if cid else None
        oid = "op-" + uuid.uuid4().hex[:12]
        with self.connect() as db:
            db.execute("INSERT INTO operations VALUES(?,?,?,?,?,?,?,?,?)", (oid, cid, cluster["name"] if cluster else "Федерация", action, details, "queued", "Ожидает выполнения", now(), None))
        return oid

    def audit(self, cid, action, message, status):
        cluster = self.get_cluster(cid) if cid else None
        oid = "op-" + uuid.uuid4().hex[:12]
        timestamp = now()
        with self.connect() as db:
            db.execute("INSERT INTO operations VALUES(?,?,?,?,?,?,?,?,?)",
                       (oid, cid, cluster["name"] if cluster else "Федерация", action, "{}",
                        status, message, timestamp, timestamp))
        return oid

    def update_operation(self, oid, status, message):
        with self.connect() as db:
            db.execute("UPDATE operations SET status=?,message=?,finished_at=? WHERE id=?", (status, message, None if status in ("queued", "running") else now(), oid))

    def list_operations(self, limit=100):
        with self.connect() as db:
            return [dict(r) for r in db.execute("SELECT * FROM operations ORDER BY created_at DESC LIMIT ?", (limit,))]

    def get_operation(self, oid):
        with self.connect() as db:
            row = db.execute("SELECT * FROM operations WHERE id=?", (oid,)).fetchone()
            return dict(row) if row else None
