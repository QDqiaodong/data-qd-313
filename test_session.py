import unittest

from demo import exchange, exercise


class SessionTests(unittest.TestCase):
    def test_negotiated_operation_controls_real_dispatch(self):
        old, new = exercise()
        self.assertEqual(old, ({'version': 1, 'operations': ['count']},
                               [{'error': 'operation not negotiated'}, {'total': 2}]))
        self.assertEqual(new, ({'version': 2, 'operations': ['batch', 'count']}, [{'total': 5}]))

    def test_required_feature_blocks_incompatible_handshake(self):
        welcome, delivered = exchange([1, 2], ['batch'], [], offered=(1,))
        self.assertEqual(welcome, {'error': 'no compatible version and capabilities'})
        self.assertEqual(delivered, [])

    def test_invalid_batch_never_applies_a_prefix(self):
        _, results = exchange([2], [], [{'op': 'batch', 'values': [9, -1]}, {'op': 'count', 'value': 2}])
        self.assertEqual(results, [{'error': 'invalid counter values'}, {'total': 2}])
