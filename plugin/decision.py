"""纯业务决策：类型化证据输入到任务状态、会话活动、结果交付与复查策略。"""

from __future__ import annotations

from dataclasses import dataclass, field

EVENT_GAP = "event_gap"
TERMINAL_STATES = frozenset({"completed", "canceled", "failed"})
FAILURE_REASONS = frozenset({
    "ERROR",
    "MAX_INVOCATIONS",
    "MAX_FORCED_INVOCATIONS",
    "MAX_TOKEN_BUDGET_EXCEEDED",
})
NEEDS_INPUT_REASONS = frozenset({
    "NEEDS_INPUT",
    "NEED_USER_INPUT",
    "USER_ACTION_REQUIRED",
    "USER_INPUT_REQUIRED",
    "WAITING_FOR_INPUT",
    "WAITING_FOR_USER",
    "WAITING_FOR_APPROVAL",
    "APPROVAL_REQUIRED",
})
KNOWN_STOP_REASONS = frozenset({"NO_TOOL_CALL", "USER_CANCELED"}) | FAILURE_REASONS
MISSING_REASONS = frozenset({
    "missing_stop",
    "result_incomplete",
    "input_unverified",
    "unknown_termination",
})
REJECTION_REASONS = frozenset({
    "initial_rejected", "first_input_rejected", "rejected",
})

RECHECK_STOP = "stop"
RECHECK_POLL = "poll"
RECHECK_MISSING = "missing"
RECHECK_CANCEL = "cancel"
RECHECK_UNKNOWN = "unknown"


@dataclass(frozen=True)
class Activity:
    fully_idle: bool
    reason: str | None = None
    step: int | None = None
    generation: int | None = None
    # 收到 Stop 时主记录的文件身份快照，用于区分“记录先于 Stop”与“新记录晚于 Stop”。
    file_state: tuple | None = field(default=None, compare=False, repr=False)


@dataclass(frozen=True)
class Evidence:
    terminal_state: str | None = None
    terminal_reason: str | None = None
    current_state: str | None = None
    delivery: str | None = None
    reason: str | None = None
    target_mismatch: bool = False
    target_error: str | None = None
    stale: bool = False
    ambiguous_input: bool = False
    ambiguous_closed: bool = True
    history_changed: bool = False
    event_gap: bool = False
    input_step: int | None = None
    input_unverified: bool = False
    run_state: str | None = None
    fresh_idle: bool = False
    pending_background: int = 0
    background_unknown: bool = False
    stops: tuple[Activity, ...] = ()
    reply_step: int | None = None
    reply_nonempty: bool = True
    reply_has_tools: bool = False
    last_step: int | None = None
    last_notice_step: int | None = None
    canceled_step: int | None = None
    canceled_continued: bool = False
    partial_line: bool = False
    transcript_missing: bool = False
    result_incomplete: bool = False
    resource_limit: bool = False
    sensitive_result: bool = False


@dataclass(frozen=True)
class DecisionPolicy:
    retry_budget_exhausted: bool = False
    cancel_confirmed: bool = True
    needs_input: bool = False
    receipt_pending: bool = False


@dataclass(frozen=True)
class Decision:
    state: str
    reason: str | None
    delivery: str | None
    activity: str
    release_slot: bool = False
    candidate_reply_step: int | None = None
    recheck: str = RECHECK_POLL


# ---------- 有效 Stop 与会话活动 ----------

def newer_evidence_after_stop(evidence: Evidence, stop: Activity) -> bool:
    """S− 之后是否出现可重新判断的完成通知、最终回复或取消证据。"""
    step = stop.step
    if type(step) is not int:
        return False
    for value in (evidence.last_notice_step, evidence.reply_step,
                  evidence.canceled_step):
        if type(value) is int and value > step:
            return True
    return False


def whole_session_clear(evidence: Evidence) -> bool:
    """整个会话已核实无活动且存在可信的完整结束证据。"""
    if evidence.pending_background > 0:
        return False
    if evidence.background_unknown:
        return False
    if evidence.partial_line or evidence.transcript_missing:
        return False
    if evidence.run_state != "RUN_STATE_IDLE":
        return False
    if not evidence.fresh_idle:
        return False
    latest = evidence.stops[-1] if evidence.stops else None
    if evidence.ambiguous_input:
        if not evidence.ambiguous_closed:
            return False
        if latest is None:
            return False
        if (isinstance(latest.step, int) and isinstance(evidence.last_step, int)
                and latest.step < evidence.last_step):
            return False
    if latest is not None:
        if not latest.fully_idle:
            return False
        return isinstance(latest.reason, str) and latest.reason in KNOWN_STOP_REASONS
    if evidence.canceled_step is not None:
        return (not evidence.canceled_continued
                and evidence.reply_step is None)
    return False


def reply_ready(evidence: Evidence, last_step: int | None) -> bool:
    if evidence.input_step is None or evidence.reply_step is None:
        return False
    if evidence.reply_step <= evidence.input_step:
        return False
    if (evidence.last_notice_step is not None
            and evidence.reply_step <= evidence.last_notice_step):
        return False
    if last_step is not None and evidence.reply_step != last_step:
        return False
    if not evidence.reply_nonempty:
        return False
    if evidence.reply_has_tools:
        return False
    return True


def unresolved_notice_with_closed_tail(evidence: Evidence) -> bool:
    """S+、IDLE、末尾回复均出现，但有通知补读未决时按缺失记录复查。"""
    if not evidence.result_incomplete:
        return False
    if evidence.pending_background <= 0:
        return False
    if evidence.partial_line or evidence.transcript_missing:
        return False
    if evidence.run_state != "RUN_STATE_IDLE":
        return False
    if not evidence.fresh_idle:
        return False
    last_step = evidence.last_step if evidence.last_step is not None else evidence.reply_step
    return reply_ready(evidence, last_step)


def end_candidate(evidence: Evidence) -> bool:
    """已存在可结束的收尾候选，用于决定缺失证据是否按退避复查。"""
    if (evidence.target_mismatch or evidence.target_error
            or evidence.event_gap or evidence.history_changed
            or evidence.ambiguous_input):
        return False
    if evidence.terminal_state is not None:
        return False
    if evidence.input_step is None:
        if evidence.delivery not in ("accepted", "created_only", "unknown"):
            return False
        if evidence.input_unverified:
            return True
        return bool(evidence.fresh_idle or evidence.transcript_missing)
    if evidence.background_unknown:
        return False
    stops = list(evidence.stops)
    if stops and not stops[-1].fully_idle:
        if not newer_evidence_after_stop(evidence, stops[-1]):
            return False
        stops = []
    latest = stops[-1] if stops else None
    if latest is not None and latest.fully_idle:
        if latest.reason == "USER_CANCELED" or latest.reason in NEEDS_INPUT_REASONS:
            return True
        if latest.reason in FAILURE_REASONS:
            return True
        if latest.reason != "NO_TOOL_CALL":
            return True
        if (evidence.pending_background > 0
                and not unresolved_notice_with_closed_tail(evidence)):
            return False
        return True
    if evidence.pending_background > 0:
        return False
    if (evidence.canceled_step is not None and evidence.input_step is not None
            and not evidence.canceled_continued
            and evidence.canceled_step > evidence.input_step):
        return bool(evidence.fresh_idle or evidence.partial_line
                    or evidence.transcript_missing)
    return bool(evidence.fresh_idle or evidence.partial_line
                or evidence.transcript_missing)


def _activity_for_waiting(evidence: Evidence) -> str:
    if (evidence.pending_background > 0
            or evidence.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING")):
        return "busy"
    return "unknown"


def _delivery_update(evidence: Evidence, *, blocked: bool = False,
                     receipt_pending: bool = False,
                     stale: bool = False) -> str | None:
    if receipt_pending or stale or blocked:
        return evidence.delivery
    if (evidence.input_step is not None
            and evidence.delivery in (None, "created_only", "unknown")):
        return "accepted"
    return evidence.delivery


def _decision(evidence: Evidence, policy: DecisionPolicy, *,
              state: str, reason: str | None, activity: str,
              release: bool = False, candidate: int | None = None,
              recheck: str | None = None, blocked: bool = False,
              receipt_pending: bool = False, stale: bool = False) -> Decision:
    delivery = _delivery_update(
        evidence, blocked=blocked, receipt_pending=receipt_pending,
        stale=stale)
    if recheck is None:
        recheck = RECHECK_STOP if release else RECHECK_POLL
    return Decision(state, reason, delivery, activity, release, candidate, recheck)


def _terminal_decision(evidence: Evidence, policy: DecisionPolicy) -> Decision:
    state = evidence.terminal_state
    reason = (evidence.terminal_reason
              if evidence.terminal_reason is not None else evidence.reason)
    if whole_session_clear(evidence):
        activity = "clear"
    elif evidence.pending_background > 0 or evidence.background_unknown:
        activity = "busy" if evidence.pending_background > 0 else "unknown"
    else:
        activity = "unknown"
    release = bool(activity == "clear" and not evidence.stale)
    if (not evidence.stale and state == "failed"
            and reason in REJECTION_REASONS
            and evidence.fresh_idle and evidence.pending_background == 0
            and not evidence.background_unknown
            and not evidence.partial_line and not evidence.transcript_missing):
        activity = "clear"
        release = True
    recheck = RECHECK_STOP if release else RECHECK_POLL
    return Decision(state, reason, evidence.delivery, activity,
                    release, None, recheck)


def decide(evidence: Evidence, policy: DecisionPolicy | None = None) -> Decision:
    """按优先级把一致的观察事实映射为状态、原因、活动、释放与复查策略。"""
    if policy is None:
        policy = DecisionPolicy()
    if not isinstance(evidence, Evidence):
        raise TypeError("evidence must be Evidence")
    if not isinstance(policy, DecisionPolicy):
        raise TypeError("policy must be DecisionPolicy")

    # 1. 已终态：保留快照，只更新会话活动。
    if evidence.terminal_state in TERMINAL_STATES:
        return _terminal_decision(evidence, policy)

    # 2. 未回执任务只积累证据，不提前结算或升级投递。
    if evidence.delivery is None or policy.receipt_pending:
        return Decision("dispatching", evidence.reason, None, "busy",
                        False, None, RECHECK_POLL)

    # 3. 明确拒绝。
    if evidence.delivery == "rejected":
        reason = evidence.reason or "rejected"
        special_release = bool(
            not evidence.stale and reason in REJECTION_REASONS
            and evidence.fresh_idle and evidence.pending_background == 0
            and not evidence.background_unknown
            and not evidence.partial_line and not evidence.transcript_missing)
        activity = "clear" if special_release else "unknown"
        recheck = RECHECK_STOP if special_release else RECHECK_POLL
        return Decision("failed", reason, evidence.delivery, activity,
                        special_release, None, recheck)

    # 4. 失联：保留在途状态与既有快照，不升级、不释放。
    if evidence.stale:
        state = evidence.current_state or evidence.reason or "uncertain"
        activity = "busy" if state == "dispatching" else "unknown"
        return Decision(state, evidence.reason, evidence.delivery,
                        activity, False, None, RECHECK_POLL)

    # 5. 单一目标失效。
    if evidence.target_error:
        return _decision(
            evidence, policy, state="uncertain", reason=evidence.target_error,
            activity="unknown", release=True, recheck=RECHECK_STOP,
            blocked=True)

    # 6. 目标冲突、事件缺口、历史与输入冲突、超限。
    if evidence.target_mismatch:
        return _decision(
            evidence, policy, state="uncertain", reason="target_mismatch",
            activity="unknown", recheck=RECHECK_UNKNOWN, blocked=True)
    if evidence.event_gap:
        return _decision(
            evidence, policy, state="uncertain", reason="event_gap",
            activity="unknown", recheck=RECHECK_UNKNOWN)
    if evidence.history_changed:
        return _decision(
            evidence, policy, state="uncertain", reason="history_changed",
            activity="unknown", recheck=RECHECK_UNKNOWN)
    if evidence.ambiguous_input:
        clear = whole_session_clear(evidence)
        activity = "clear" if clear else _activity_for_waiting(evidence)
        release = clear
        return _decision(
            evidence, policy, state="uncertain", reason="ambiguous_input",
            activity=activity, release=release,
            recheck=RECHECK_STOP if release else RECHECK_UNKNOWN)
    if evidence.resource_limit:
        return _decision(
            evidence, policy, state="uncertain", reason="resource_limit",
            activity="unknown", recheck=RECHECK_UNKNOWN)

    # 7. 输入尚未核实。
    if evidence.input_step is None:
        if evidence.input_unverified:
            if policy.retry_budget_exhausted:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="input_unverified", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            return _decision(
                evidence, policy, state="verifying", reason=None,
                activity="unknown", recheck=RECHECK_MISSING)
        if evidence.delivery == "accepted":
            if policy.retry_budget_exhausted:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="input_unverified", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            retry = bool(evidence.fresh_idle or evidence.transcript_missing)
            return _decision(
                evidence, policy, state="accepted", reason=None,
                activity="busy", recheck=RECHECK_MISSING if retry else RECHECK_POLL)
        if evidence.delivery in ("created_only", "unknown"):
            if policy.retry_budget_exhausted:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="input_unverified", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            recheck = (RECHECK_MISSING if end_candidate(evidence)
                       else RECHECK_UNKNOWN)
            return _decision(
                evidence, policy, state="uncertain", reason=evidence.reason,
                activity="unknown", recheck=recheck)
        return _decision(
            evidence, policy, state="uncertain", reason=evidence.reason,
            activity="unknown", recheck=RECHECK_UNKNOWN)

    # 8. 需要用户输入。
    latest = evidence.stops[-1] if evidence.stops else None
    latest_reason = latest.reason if latest is not None else None
    if policy.needs_input or (
            latest_reason is not None and latest_reason in NEEDS_INPUT_REASONS):
        return _decision(
            evidence, policy, state="needs_input", reason=None,
            activity="busy", recheck=RECHECK_POLL)

    # 9. S−：无更新证据时保持运行，有更新证据时按无有效 S+ 重判。
    stops = evidence.stops
    if latest is not None and not latest.fully_idle:
        if not newer_evidence_after_stop(evidence, latest):
            return _decision(
                evidence, policy, state="running", reason=None,
                activity="busy", recheck=RECHECK_POLL)
        stops = ()
        latest = None

    # 10. 有效 S+。
    if latest is not None and latest.fully_idle:
        reason = latest.reason
        if reason == "USER_CANCELED":
            if evidence.background_unknown:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="activity_unknown", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            if (evidence.run_state != "RUN_STATE_IDLE"
                    or not evidence.fresh_idle or evidence.partial_line
                    or evidence.transcript_missing):
                if policy.retry_budget_exhausted:
                    return _decision(
                        evidence, policy, state="uncertain",
                        reason="result_incomplete", activity="unknown",
                        recheck=RECHECK_UNKNOWN)
                return _decision(
                    evidence, policy, state="verifying", reason=None,
                    activity="unknown", recheck=RECHECK_MISSING)
            clear = whole_session_clear(evidence)
            activity = "clear" if clear else (
                "busy" if evidence.pending_background > 0 else "unknown")
            release = clear
            return _decision(
                evidence, policy, state="canceled", reason="USER_CANCELED",
                activity=activity, release=release,
                recheck=RECHECK_STOP if release else RECHECK_POLL)
        if reason in FAILURE_REASONS:
            if evidence.background_unknown:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="activity_unknown", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            if (evidence.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING")
                    or not evidence.fresh_idle or evidence.partial_line
                    or evidence.transcript_missing):
                if policy.retry_budget_exhausted:
                    return _decision(
                        evidence, policy, state="uncertain",
                        reason="result_incomplete", activity="unknown",
                        recheck=RECHECK_UNKNOWN)
                return _decision(
                    evidence, policy, state="verifying", reason=None,
                    activity="unknown", recheck=RECHECK_MISSING)
            clear = whole_session_clear(evidence)
            activity = "clear" if clear else (
                "busy" if evidence.pending_background > 0 else "unknown")
            release = clear
            return _decision(
                evidence, policy, state="failed", reason=reason,
                activity=activity, release=release,
                recheck=RECHECK_STOP if release else RECHECK_POLL)
        if reason != "NO_TOOL_CALL":
            if policy.retry_budget_exhausted:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="unknown_termination", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            return _decision(
                evidence, policy, state="verifying", reason=None,
                activity="unknown", recheck=RECHECK_MISSING)

        if evidence.background_unknown:
            return _decision(
                evidence, policy, state="uncertain", reason="activity_unknown",
                activity="unknown", recheck=RECHECK_UNKNOWN)
        if (evidence.pending_background > 0
                and not unresolved_notice_with_closed_tail(evidence)):
            return _decision(
                evidence, policy, state="running", reason=None,
                activity="busy", recheck=RECHECK_POLL)
        if evidence.partial_line or evidence.transcript_missing:
            if policy.retry_budget_exhausted:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="result_incomplete", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            return _decision(
                evidence, policy, state="verifying", reason=None,
                activity="unknown", recheck=RECHECK_MISSING)
        if not evidence.fresh_idle or evidence.run_state != "RUN_STATE_IDLE":
            if policy.retry_budget_exhausted:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="result_incomplete", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            return _decision(
                evidence, policy, state="verifying", reason=None,
                activity="unknown", recheck=RECHECK_MISSING)

        last_step = evidence.last_step
        if last_step is None:
            last_step = evidence.reply_step
        ready = reply_ready(evidence, last_step)
        if evidence.sensitive_result and ready:
            clear = whole_session_clear(evidence)
            activity = "clear" if clear else "unknown"
            return _decision(
                evidence, policy, state="uncertain", reason="sensitive_result",
                activity=activity, release=clear,
                recheck=RECHECK_STOP if clear else RECHECK_UNKNOWN)
        if evidence.result_incomplete or not ready:
            if policy.retry_budget_exhausted:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="result_incomplete", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            return _decision(
                evidence, policy, state="verifying", reason=None,
                activity="unknown", recheck=RECHECK_MISSING)
        clear = whole_session_clear(evidence)
        activity = "clear" if clear else "unknown"
        return _decision(
            evidence, policy, state="completed", reason="NO_TOOL_CALL",
            activity=activity, release=clear,
            candidate=evidence.reply_step,
            recheck=RECHECK_STOP if clear else RECHECK_POLL)

    # 11. 无有效 S+ 时的取消步骤。
    canceled_step = evidence.canceled_step
    if (canceled_step is not None
            and canceled_step > evidence.input_step
            and not evidence.canceled_continued):
        if evidence.background_unknown:
            return _decision(
                evidence, policy, state="uncertain", reason="activity_unknown",
                activity="unknown", recheck=RECHECK_UNKNOWN)
        if evidence.pending_background > 0:
            return _decision(
                evidence, policy, state="running", reason=None,
                activity="busy", recheck=RECHECK_POLL)
        if evidence.partial_line or evidence.transcript_missing:
            if policy.retry_budget_exhausted:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="result_incomplete", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            return _decision(
                evidence, policy, state="verifying", reason=None,
                activity="unknown", recheck=RECHECK_MISSING)
        if evidence.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
            return _decision(
                evidence, policy, state="running", reason=None,
                activity="busy", recheck=RECHECK_POLL)
        if not evidence.fresh_idle or evidence.run_state != "RUN_STATE_IDLE":
            if not evidence.partial_line and not evidence.transcript_missing:
                if not end_candidate(evidence):
                    return _decision(
                        evidence, policy, state="verifying", reason=None,
                        activity="unknown", recheck=RECHECK_POLL)
                if policy.retry_budget_exhausted:
                    return _decision(
                        evidence, policy, state="uncertain",
                        reason="missing_stop", activity="unknown",
                        recheck=RECHECK_UNKNOWN)
                return _decision(
                    evidence, policy, state="verifying", reason=None,
                    activity="unknown", recheck=RECHECK_MISSING)
            if policy.retry_budget_exhausted:
                return _decision(
                    evidence, policy, state="uncertain",
                    reason="missing_stop", activity="unknown",
                    recheck=RECHECK_UNKNOWN)
            return _decision(
                evidence, policy, state="verifying", reason=None,
                activity="unknown", recheck=RECHECK_MISSING)
        if not policy.cancel_confirmed:
            return _decision(
                evidence, policy, state="verifying", reason=None,
                activity="busy", recheck=RECHECK_CANCEL)
        return _decision(
            evidence, policy, state="canceled", reason="canceled_step",
            activity="clear", release=True, recheck=RECHECK_STOP)

    # 12. 未结后台、运行中或仅缺 S+。
    if evidence.background_unknown:
        return _decision(
            evidence, policy, state="uncertain", reason="activity_unknown",
            activity="unknown", recheck=RECHECK_UNKNOWN)
    if evidence.pending_background > 0:
        return _decision(
            evidence, policy, state="running", reason=None,
            activity="busy", recheck=RECHECK_POLL)
    if evidence.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
        return _decision(
            evidence, policy, state="running", reason=None,
            activity="busy", recheck=RECHECK_POLL)

    if evidence.fresh_idle and evidence.run_state == "RUN_STATE_IDLE":
        last_step = evidence.last_step
        if last_step is None:
            last_step = evidence.reply_step
        if (evidence.result_incomplete
                or (evidence.reply_step is not None
                    and not reply_ready(evidence, last_step))):
            missing_reason = "result_incomplete"
        else:
            missing_reason = "missing_stop"
        if policy.retry_budget_exhausted:
            return _decision(
                evidence, policy, state="uncertain", reason=missing_reason,
                activity="unknown", recheck=RECHECK_UNKNOWN)
        return _decision(
            evidence, policy, state="verifying", reason=None,
            activity="unknown", recheck=RECHECK_MISSING)

    if evidence.delivery == "accepted":
        return _decision(
            evidence, policy, state="running", reason=None,
            activity="busy", recheck=RECHECK_POLL)
    if evidence.delivery in ("created_only", "unknown"):
        return _decision(
            evidence, policy, state="running", reason=None,
            activity="unknown", recheck=RECHECK_POLL)
    return _decision(
        evidence, policy, state="running", reason=None,
        activity=_activity_for_waiting(evidence), recheck=RECHECK_POLL)
