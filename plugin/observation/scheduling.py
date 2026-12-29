"""每条会话独立的观察调度。只计算核验条件和截止时间，不发起 I/O。"""

from __future__ import annotations

from typing import TYPE_CHECKING, Callable

import limits
from observation.decision import (
    RECHECK_CANCEL, RECHECK_MISSING, RECHECK_UNKNOWN, Decision, DecisionPolicy, Evidence,
)

if TYPE_CHECKING:
    from observation.observer import ObservationState

MAX_MISSING_CHECKS = len(limits.VERIFY_BACKOFF)


class ObservationSchedule:
    def __init__(self, clock: Callable[[], float], backoff: tuple[float, ...] | None = None):
        self.clock = clock
        self.poll_backoff = limits.POLL_BACKOFF if backoff is None else tuple(backoff)
        self.verify_backoff = limits.VERIFY_BACKOFF if backoff is None else tuple(backoff)
        self.retries_done = 0
        self.retry_at: float | None = None
        self.last_stamp: tuple | None = None
        self.last_delivery: str | None = None
        self.poll_count = 0
        self.observed_version: int | None = None
        self.check_at = clock()
        self.recheck: str | None = None

    def needs_conversation(self, previous: ObservationState, cand: ObservationState,
                           version: int, task_state: str) -> bool:
        now = self.clock()
        # 外部回执和活动都会改变版本，普通 status / wait 只唤醒。
        if (version != self.observed_version
                or now >= self.check_at
                or (self.retry_at is not None and now >= self.retry_at)):
            return True
        if task_state != "running":
            return cand != previous
        before, after = previous.evidence, cand.evidence
        # 已确认运行中的普通工具进展只更新本地事实。
        return (after.latest_input_step != before.latest_input_step
                or cand.canceled_background != previous.canceled_background
                or after.last_notice_step != before.last_notice_step
                or after.last_canceled_step != before.last_canceled_step
                or (after.reply_step is not None and after.reply_step != before.reply_step)
                or after.result_incomplete != before.result_incomplete
                or cand.partial_line != previous.partial_line
                or cand.transcript_missing != previous.transcript_missing)

    @staticmethod
    def _stamp(cand: ObservationState, evidence: Evidence, observed_mismatch: bool,
               budget_failed: bool) -> tuple:
        """仅实际进展和外部回执变化重置退避，单纯唤醒不消耗复查次数。"""
        facts = cand.evidence
        return (
            cand.last_step,
            tuple((item.fully_idle, item.reason, item.step, item.generation)
                  for item in cand.stops),
            cand.execution_generation,
            cand.observed_idle,
            cand.tool_after_stop,
            evidence.event_gap,
            facts.input_step,
            facts.input_first_seen,
            facts.input_unverified,
            facts.ambiguous_input,
            facts.last_ambiguous_step,
            facts.first_input_mismatch,
            observed_mismatch,
            evidence.history_changed,
            cand.transcript_missing,
            cand.partial_line,
            facts.background_unknown,
            tuple(sorted(facts.pending)),
            cand.canceled_background,
            cand.cancel_boundary,
            facts.last_notice_step,
            tuple(sorted(facts.notice_unresolved)),
            tuple(sorted(facts.background_unresolved)),
            tuple(sorted(facts.input_unresolved)),
            tuple(sorted(facts.reply_unresolved)),
            facts.reply_step,
            facts.reply_model,
            facts.sensitive_result,
            facts.resource_limit,
            facts.notice_limit,
            facts.result_incomplete,
            facts.last_canceled_step,
            facts.after_canceled_activity,
            evidence.run_state,
            budget_failed,
            facts.history_changed,
        )

    def policy(self, cand: ObservationState, evidence: Evidence, *,
               observed_mismatch: bool, budget_failed: bool) -> DecisionPolicy:
        stamp = self._stamp(cand, evidence, observed_mismatch, budget_failed)
        if self.last_stamp != stamp or self.last_delivery != evidence.delivery:
            self.retries_done = 0
            self.retry_at = None
            self.poll_count = 0
        if self.retry_at is not None and self.clock() >= self.retry_at:
            self.retries_done += 1
            self.retry_at = None
        self.last_stamp = stamp
        return DecisionPolicy(
            retry_budget_exhausted=self.retries_done >= MAX_MISSING_CHECKS,
            cancel_confirmed=self.retries_done >= 1,
        )

    def update(self, decision: Decision, *, version: int, checked: bool, stale: bool) -> None:
        # 本轮确认输入也会更新 delivery，只有外部回执应重置下一轮计时。
        self.last_delivery = decision.delivery
        self.observed_version = None if stale else version
        now = self.clock()
        if checked:
            self.check_at = now + self.poll_backoff[-1]
        self.recheck = decision.recheck
        if self.recheck not in (RECHECK_MISSING, RECHECK_CANCEL):
            self.retry_at = None
        elif self.retry_at is None:
            index = self.retries_done if self.recheck == RECHECK_MISSING else 0
            self.retry_at = now + self.verify_backoff[min(index, len(self.verify_backoff) - 1)]

    def deadline(self) -> float:
        index = (-1 if self.recheck == RECHECK_UNKNOWN
                 else min(self.poll_count, len(self.poll_backoff) - 1))
        deadline = (self.retry_at if self.retry_at is not None
                    else self.clock() + self.poll_backoff[index])
        # 连续本地进展也不能推迟上游状态核验。
        return min(deadline, self.check_at)

    def on_wake(self, outcome: str) -> None:
        if outcome == "time" and self.retry_at is None:
            self.poll_count += 1
