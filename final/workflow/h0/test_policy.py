import unittest
from policy import CircuitBreaker, calibration_plan, classify, next_sample_count, replacement_allowed


class PolicyTests(unittest.TestCase):
    def test_model_protocol_error_is_not_replaced(self):
        for reason in ('model_invalid_json', 'model_wrong_tool', 'model_schema_violation'):
            self.assertEqual(classify(reason), 'agent_failure')
            self.assertFalse(replacement_allowed(reason, True, 1))

    def test_unknown_is_not_repeated(self):
        self.assertFalse(replacement_allowed('unknown_operation', True, 1))
        self.assertFalse(replacement_allowed('http_502', False, 1))
        self.assertTrue(replacement_allowed('http_502', True, 1))
        self.assertFalse(replacement_allowed('http_502', True, 2))

    def test_cost_breaker(self):
        b = CircuitBreaker()
        self.assertIsNone(b.observe(150, 100, 'agent_failure'))
        self.assertEqual(b.observe(151, 100, 'correct'), 'cost_over_1_5x')
        self.assertEqual(b.observe(1, 100, 'correct'), 'cost_over_1_5x')

    def test_infrastructure_rate(self):
        b = CircuitBreaker()
        for _ in range(19):
            self.assertIsNone(b.observe(100, 100, 'correct'))
        self.assertIsNone(b.observe(100, 100, 'infrastructure_failure'))
        self.assertEqual(b.observe(100, 100, 'infrastructure_failure'), 'infrastructure_rate_over_5_percent')
        self.assertTrue(CircuitBreaker().observe(100, 100, 'infrastructure_failure'))

    def test_checker_and_unknown_stop(self):
        self.assertEqual(CircuitBreaker().observe(10, 10, 'checker_failure'), 'checker_failure')
        self.assertEqual(CircuitBreaker().observe(10, 10, 'unknown'), 'unknown')

    def test_expansion_cannot_read_effect_direction(self):
        self.assertEqual(next_sample_count(15, [.3, .1], True), 30)
        self.assertEqual(next_sample_count(30, [.3], True), 45)
        self.assertEqual(next_sample_count(45, [.8], True), 45)
        self.assertEqual(next_sample_count(15, [.2], True), 15)
        self.assertEqual(next_sample_count(15, [.3], False), 15)

    def test_budget_does_not_spend_holds(self):
        p = calibration_plan()
        self.assertEqual(p['generation_upper_bound'], 2880)
        self.assertEqual(sum(p['allocation_nano'].values()) + p['known_nano'] + p['held_nano'], 50_000_000_000)
        self.assertGreaterEqual(p['allocation_nano']['reserve'], 5_000_000_000)


if __name__ == '__main__':
    unittest.main()
