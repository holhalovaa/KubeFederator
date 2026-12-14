import unittest
from federation import build_resources, select_and_place, validate_labels


class PlacementTests(unittest.TestCase):
    def setUp(self):
        self.clusters=[
            {"id":"a","name":"cluster-a","connected":True,"status":"online","ready_nodes":2,"node_count":2,
             "cpu_capacity_cores":8,"memory_capacity_bytes":8*1024**3,"labels":{"environment":"staging","zone":"west"}},
            {"id":"b","name":"cluster-b","connected":True,"status":"online","ready_nodes":1,"node_count":1,
             "cpu_capacity_cores":4,"memory_capacity_bytes":4*1024**3,"labels":{"environment":"staging","zone":"east"}},
            {"id":"c","name":"cluster-c","connected":False,"status":"unreachable","ready_nodes":0,"node_count":0,
             "cpu_capacity_cores":16,"memory_capacity_bytes":16*1024**3,"labels":{"environment":"production","zone":"east"}},
        ]

    def test_capacity_policy_filters_labels_and_splits_by_capacity(self):
        targets,unplaced=select_and_place(self.clusters,{"environment":"staging"},6,.5,.5,True,"capacity")
        self.assertEqual([(t["cluster_id"],t["desired_replicas"]) for t in targets],[('a',4),('b',2)])
        self.assertEqual(unplaced,0)

    def test_even_policy_and_readiness_filter(self):
        targets,unplaced=select_and_place(self.clusters,{},3,0,0,True,"even")
        self.assertEqual([t["desired_replicas"] for t in targets],[2,1])
        self.assertEqual(unplaced,0)

    def test_capacity_limit_returns_unplaced_replica_count(self):
        targets,unplaced=select_and_place(self.clusters,{"zone":"west"},20,1,1,True,"capacity")
        self.assertEqual(targets[0]["desired_replicas"],8)
        self.assertEqual(unplaced,12)

    def test_invalid_labels_are_rejected(self):
        with self.assertRaises(ValueError):
            validate_labels({"bad key":"value"})

    def test_manifests_include_federation_identity_and_resource_requests(self):
        resources=build_resources("fed-abc","web","apps","nginx:1.27",2,80,.25,.5)
        deployment=next(x for x in resources if x["kind"]=="Deployment")
        spec=deployment["spec"]
        self.assertEqual(spec["replicas"],2)
        self.assertEqual(spec["selector"]["matchLabels"]["kubefederator.io/federated-app"],"fed-abc")
        container=spec["template"]["spec"]["containers"][0]
        self.assertEqual(container["resources"]["requests"],{"cpu":"250m","memory":"512Mi"})
        self.assertEqual(len(resources),3)


if __name__=="__main__":
    unittest.main()
