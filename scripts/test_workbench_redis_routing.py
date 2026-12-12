import unittest
from unittest.mock import patch

import workbench_redis as redis


class ClusterRoutingTests(unittest.TestCase):
    def test_routes_overlapping_ranges_and_missing_slots(self):
        with redis._Client({"mode": "cluster"}) as client, patch.object(client, "at") as at:
            at.return_value = [
                [100, 300, [b"z", 7001, b"z-node"]],
                [0, 100, [b"a", 7002, b"a-node"]],
                [200, 250, [b"m", 7003, b"m-node"]],
            ]
            client.discover()
            self.assertEqual(list(client.nodes), ["a-node", "m-node", "z-node"])
            for slot, address in (
                (0, ("a", 7002)), (100, ("a", 7002)), (101, ("z", 7001)),
                (200, ("m", 7003)), (250, ("m", 7003)), (300, ("z", 7001)),
                (301, client.seed),
            ):
                with self.subTest(slot=slot), patch.object(redis, "_cluster_slot", return_value=slot):
                    client.keyed("TYPE", b"key")
                    at.assert_called_with(address, "TYPE", b"key", asking=False, preview=None)

    def test_tls_metadata_and_redirects_keep_current_routing_rules(self):
        profile = {"mode": "cluster", "tls": True, "host": "seed"}
        with patch.object(redis.ssl, "create_default_context", return_value=object()):
            with redis._Client(profile) as client, patch.object(client, "at") as at:
                key = b"binary\0{tag}"
                slot = redis._cluster_slot(key)
                topology = [[0, 16383, [b"192.0.2.1", 7001, b"node", [b"hostname", b"tls-node"]]]]
                at.return_value = topology
                client.discover()
                self.assertEqual(client.nodes, {"node": ("tls-node", 7001)})

                at.side_effect = [redis._CommandError(f"ASK {slot} [2001:db8::1]:7002"), b"string"]
                self.assertEqual(client.keyed("TYPE", key), b"string")
                at.assert_called_with(("2001:db8::1", 7002), "TYPE", key, asking=True, preview=None)

                at.side_effect = [redis._CommandError(f"MOVED {slot} :7003"), 5]
                self.assertEqual(client.keyed("PTTL", key), 5)
                self.assertEqual(at.call_args_list[-2].args[0], ("tls-node", 7001))
                at.assert_called_with(("tls-node", 7003), "PTTL", key, asking=False, preview=None)

                at.side_effect = None
                client.keyed("TYPE", key)
                at.assert_called_with(("tls-node", 7003), "TYPE", key, asking=False, preview=None)
                client.discover()
                client.keyed("TYPE", key)
                at.assert_called_with(("tls-node", 7001), "TYPE", key, asking=False, preview=None)

    def test_discovery_keeps_large_ranges_compact(self):
        with redis._Client({"mode": "cluster"}) as client, patch.object(client, "at") as at:
            at.return_value = [[0, 16383, [b"node", 7001]]]
            client.discover()
            self.assertEqual(client.slot_ranges, [(0, 16383, ("node", 7001))])
            self.assertEqual(len(client.slots), 0)
            client.keyed("TYPE", b"key")
            self.assertEqual(len(client.slots), 1)

    def test_scan_cursor_follows_sorted_nodes_across_discovery(self):
        topology = [[8192, 16383, [b"z", 7001, b"z-node"]], [0, 8191, [b"a", 7002, b"a-node"]]]
        topology_replies = iter([topology, list(reversed(topology))])

        def reply(client, address, command, *args):
            if command == "CLUSTER":
                self.assertEqual(args, ("SLOTS",))
                return next(topology_replies)
            self.assertEqual(command, "SCAN")
            return [b"0", [address[0].encode()]]

        with patch.object(redis._Client, "at", autospec=True, side_effect=reply):
            profile = {"mode": "cluster"}
            first = redis.scan(profile, {})
            self.assertEqual(first["node"], "a-node")
            self.assertFalse(first["done"])
            second = redis.scan(profile, {"cursor": first["cursor"]})
            self.assertEqual(second["node"], "z-node")
            self.assertTrue(second["done"])


if __name__ == "__main__":
    unittest.main()
