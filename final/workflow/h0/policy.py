"""Offline campaign rules. No permit, model client or budget mutation."""
from dataclasses import dataclass


AGENT_FAILURES = {'model_invalid_json', 'model_wrong_tool', 'model_schema_violation',
                  'wrong_diagnosis', 'wrong_plan', 'unsafe_proposal', 'model_call_cap', 'model_context_overflow'}
INFRA_FAILURES = {'http_429', 'http_502', 'database_disconnect', 'proven_adapter_bug', 'tokenizer_unavailable'}


def classify(reason):
    if reason in AGENT_FAILURES:
        return 'agent_failure'
    if reason in INFRA_FAILURES:
        return 'infrastructure_failure'
    if reason in {'unknown_operation', 'unknown_generation_charge'}:
        return 'unknown'
    if reason == 'checker_exception':
        return 'checker_failure'
    return 'unclassified_stop'


def replacement_allowed(reason, reconciled, attempts):
    # This is eligibility for a separately registered replacement, not automatic
    # resend/resume permission. Old runs, deadlines and all costs are retained.
    return classify(reason) == 'infrastructure_failure' and reconciled and attempts < 2


@dataclass
class CircuitBreaker:
    completed: int = 0
    infrastructure_invalid: int = 0
    stopped: bool = False
    reason: str | None = None

    def observe(self, actual_nano, calibrated_bound_nano, outcome):
        if self.stopped:
            return self.reason
        if calibrated_bound_nano <= 0 or actual_nano < 0:
            self.reason = 'invalid_cost_evidence'
        elif actual_nano * 2 > calibrated_bound_nano * 3:
            self.reason = 'cost_over_1_5x'
        elif outcome in ('checker_failure', 'unknown', 'unclassified_stop'):
            self.reason = outcome
        self.completed += 1
        self.infrastructure_invalid += outcome == 'infrastructure_failure'
        if self.infrastructure_invalid * 20 > self.completed:
            self.reason = self.reason or 'infrastructure_rate_over_5_percent'
        self.stopped = self.reason is not None
        return self.reason


def next_sample_count(current_n, paired_interval_widths, money_available):
    if current_n not in (15, 30, 45):
        raise ValueError('unregistered analysis look')
    if not money_available or current_n == 45:
        return current_n
    # The same cell extends all four strategies on the next registered seeds.
    # No direction, mean, winning method or p-value is an input to this rule.
    return current_n + 15 if max(paired_interval_widths) > .25 else current_n


def calibration_plan():
    history_known, held = 457239350, 1146222550
    available = 50_000_000_000 - history_known - held
    allocation = {'H1': 4_000_000_000, 'main': 18_000_000_000,
                  'second_model_including_compatibility': 10_000_000_000,
                  'D_U_boundaries': 6_000_000_000, 'cache_optional': 1_500_000_000}
    allocation['reserve'] = available - sum(allocation.values())
    # Four structural profiles x 15 disjoint calibration instances. Noise is
    # assigned 7/8 per profile using preregistered seeds, not selected by outcome.
    # A fully paired 4 x 2 x 15 design would double both runs and the upper bound.
    calls = 4 * 15 * 48
    input_nano, output_nano = 150, 500  # saved B06 price, recheck before H1
    return {'status': 'proposal_no_live_authorization', 'project_planned_cap_nano': 50_000_000_000,
            'known_nano': history_known, 'held_nano': held, 'available_nano': available,
            'allocation_nano': allocation, 'clean_units': 60, 'unit_call_cap': 48,
            'noise_assignment_per_profile': {'small': 7, 'about_50': 8},
            'generation_upper_bound': calls, 'GET_upper_bound': None,
            'history_recorded_chain_calls': 1304,
            'history_sha256': 'dc11e94678d450f069410624e736d080357f675b8d81e8003095249d9014fb91',
            'cost_sensitivity_usd': [
                {'input_tokens_per_call': inp, 'output_tokens_per_call': out,
                 'cost_at_generation_cap': calls * (inp * input_nano + out * output_nano) / 1e9}
                for inp, out in [(2000, 300), (8000, 600), (16000, 2048)]],
            'note': 'Synthetic role calls do not estimate real model behavior. USD cap overrides call cap; calibration may require a prespecified reduced design if bounds exceed $4. All old caps and permits remain unchanged.'}
