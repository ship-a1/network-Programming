"""Pure in-memory tests for the multi-room queue state machine.

No sockets are opened.  Run from the project root::

    python -m unittest server.test_queue -v
"""

from __future__ import annotations

import unittest

from server.queue import QueueState


class MultiRoomQueueTests(unittest.TestCase):
    def setUp(self) -> None:
        self.queue = QueueState()

    def _execute(self, kind, role, request_id, data):
        return self.queue.execute(
            client_id="test-client",
            request_type=kind,
            role=role,
            request_id=request_id,
            data=data,
        )

    def _register(self, count):
        tickets = []
        for i in range(1, count + 1):
            result = self._execute("REGISTER", "register", f"reg-{i}", {"dept": "A"})
            self.assertEqual(result.message_type, "ACK")
            tickets.append(result.data["ticket_no"])
        return tickets

    def _assert_current_matches_rooms(self, snapshot):
        """current 必须是单对象，且与 rooms 中同一条自洽（B 的严格校验依赖它）。"""
        current = snapshot["current"]
        self.assertIsInstance(current, dict)
        self.assertIsInstance(current["ticket_no"], str)
        self.assertIsInstance(current["room"], str)
        self.assertEqual(
            snapshot["rooms"][current["room"]]["ticket_no"],
            current["ticket_no"],
        )

    def test_three_rooms_can_call_patients_concurrently(self):
        tickets = self._register(3)
        seen_seq = []
        for i, room in enumerate(("1", "2", "3"), 1):
            result = self._execute("CALL_NEXT", "doctor", f"call-{i}", {"room": room})
            self.assertEqual(result.message_type, "ACK")
            self.assertEqual(result.data["ticket_no"], tickets[i - 1])
            self.assertEqual(result.data["room"], room)
            seen_seq.append(result.seq)

        snapshot = self.queue.snapshot()
        self.assertEqual(snapshot["rooms"], {
            "1": {"ticket_no": tickets[0]},
            "2": {"ticket_no": tickets[1]},
            "3": {"ticket_no": tickets[2]},
        })
        self.assertEqual(seen_seq, [4, 5, 6])
        self.assertEqual(snapshot["seq"], 6)
        self.assertEqual(snapshot["stats"]["total"], 3)
        self.assertEqual(snapshot["stats"]["waiting"], 0)
        self._assert_current_matches_rooms(snapshot)

    def test_same_room_second_call_is_rejected_without_changing_seq(self):
        self._register(3)
        first = self._execute("CALL_NEXT", "doctor", "call-1", {"room": "1"})
        second = self._execute("CALL_NEXT", "doctor", "call-dup", {"room": "1"})
        self.assertEqual(first.message_type, "ACK")
        self.assertEqual(second.message_type, "ERROR")
        self.assertEqual(second.code, 2003)
        self.assertIn("该诊室", second.message)
        self.assertFalse(second.changed)
        self.assertEqual(self.queue.current_seq, first.seq)
        self.assertEqual(list(self.queue.snapshot()["rooms"]), ["1"])

    def test_other_rooms_unaffected_when_one_finishes(self):
        tickets = self._register(3)
        for i, room in enumerate(("1", "2", "3"), 1):
            self._execute("CALL_NEXT", "doctor", f"call-{i}", {"room": room})
        result = self._execute("FINISH", "doctor", "fin-1", {"ticket_no": tickets[0]})
        self.assertEqual(result.message_type, "ACK")
        snapshot = self.queue.snapshot()
        self.assertEqual(snapshot["rooms"], {
            "2": {"ticket_no": tickets[1]},
            "3": {"ticket_no": tickets[2]},
        })
        self.assertEqual(snapshot["stats"]["done"], 1)
        self.assertEqual(snapshot["seq"], 7)
        # room 1 释放后可以再次叫号（先补一张候诊票，否则会回 2001）
        self._execute("REGISTER", "register", "reg-4", {"dept": "A"})
        again = self._execute("CALL_NEXT", "doctor", "call-again", {"room": "1"})
        self.assertEqual(again.message_type, "ACK")
        self.assertIn("1", self.queue.snapshot()["rooms"])

    def test_recall_targets_only_its_own_room(self):
        tickets = self._register(3)
        for i, room in enumerate(("1", "2", "3"), 1):
            self._execute("CALL_NEXT", "doctor", f"call-{i}", {"room": room})
        result = self._execute("RECALL", "doctor", "rec-2", {"ticket_no": tickets[1]})
        self.assertEqual(result.message_type, "ACK")
        self.assertEqual(result.data["room"], "2")
        snapshot = self.queue.snapshot()
        self.assertEqual(set(snapshot["rooms"]), {"1", "2", "3"})
        self.assertEqual(snapshot["rooms"]["2"]["ticket_no"], tickets[1])
        self.assertEqual(snapshot["seq"], 7)
        self._assert_current_matches_rooms(snapshot)

    def test_skip_in_one_room_leaves_others_calling(self):
        tickets = self._register(3)
        for i, room in enumerate(("1", "2", "3"), 1):
            self._execute("CALL_NEXT", "doctor", f"call-{i}", {"room": room})
        result = self._execute("SKIP", "doctor", "skip-3", {"ticket_no": tickets[2]})
        self.assertEqual(result.message_type, "ACK")
        snapshot = self.queue.snapshot()
        self.assertEqual(set(snapshot["rooms"]), {"1", "2"})
        self.assertEqual(snapshot["stats"]["skipped"], 1)
        self._assert_current_matches_rooms(snapshot)

    def test_empty_queue_still_returns_2001(self):
        result = self._execute("CALL_NEXT", "doctor", "call-empty", {"room": "1"})
        self.assertEqual(result.message_type, "ERROR")
        self.assertEqual(result.code, 2001)
        self.assertEqual(self.queue.snapshot()["rooms"], {})
        self.assertIsNone(self.queue.snapshot()["current"])

    def test_no_calling_ticket_gives_null_current_and_empty_rooms(self):
        self._register(2)
        snapshot = self.queue.snapshot()
        self.assertIsNone(snapshot["current"])
        self.assertEqual(snapshot["rooms"], {})
        self.assertEqual(snapshot["stats"]["waiting"], 2)


if __name__ == "__main__":
    unittest.main()
