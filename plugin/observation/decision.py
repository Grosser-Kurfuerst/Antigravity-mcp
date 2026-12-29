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
    background_canceled: bool = False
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

    @property
    def upstream_active(self) -> bool:
        return self.run_state in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING")

    @property
    def idle_confirmed(self) -> bool:
        return self.fresh_idle and self.run_state == "RUN_STATE_IDLE"

    @property
    def transcript_incomplete(self) -> bool:
        return self.partial_line or self.transcript_missing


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
    if (evidence.pending_background > 0 or evidence.background_unknown
            or evidence.transcript_incomplete or not evidence.idle_confirmed):
        return False
    latest = evidence.stops[-1] if evidence.stops else None
    if evidence.ambiguous_input:
        if not evidence.ambiguous_closed or latest is None:
            return False
        if (isinstance(latest.step, int) and isinstance(evidence.last_step, int)
                and latest.step < evidence.last_step):
            return False
    if latest is not None:
        return (latest.fully_idle and isinstance(latest.reason, str)
                and latest.reason in KNOWN_STOP_REASONS)
    return (evidence.canceled_step is not None and not evidence.canceled_continued
            and evidence.reply_step is None)


def reply_ready(evidence: Evidence) -> bool:
    """只接受本轮输入和最后一次后台通知之后、位于记录末尾的普通回复。"""
    step = evidence.reply_step
    return (step is not None and evidence.input_step is not None
            and step > evidence.input_step
            and (evidence.last_notice_step is None or step > evidence.last_notice_step)
            and (evidence.last_step is None or step == evidence.last_step)
            and evidence.reply_nonempty and not evidence.reply_has_tools)


def _rejection_clear(evidence: Evidence, reason: str | None) -> bool:
    return (not evidence.stale and reason in REJECTION_REASONS
            and evidence.fresh_idle and evidence.pending_background == 0
            and not evidence.background_unknown and not evidence.transcript_incomplete)


def _decision(evidence: Evidence, *, state: str, reason: str | None = None,
              activity: str, release: bool = False,
              candidate: int | None = None, recheck: str | None = None,
              blocked: bool = False) -> Decision:
    delivery = evidence.delivery
    if (not blocked and evidence.input_step is not None
            and delivery in (None, "created_only", "unknown")):
        delivery = "accepted"
    if recheck is None:
        recheck = RECHECK_STOP if release else RECHECK_POLL
    return Decision(state, reason, delivery, activity, release, candidate, recheck)


def _uncertain(evidence: Evidence, reason: str | None, *, blocked: bool = False) -> Decision:
    return _decision(evidence, state="uncertain", reason=reason, activity="unknown",
                     recheck=RECHECK_UNKNOWN, blocked=blocked)


def _missing_decision(evidence: Evidence, policy: DecisionPolicy, reason: str) -> Decision:
    if policy.retry_budget_exhausted:
        return _uncertain(evidence, reason)
    return _decision(evidence, state="verifying", activity="unknown", recheck=RECHECK_MISSING)


def _running(evidence: Evidence) -> Decision:
    return _decision(evidence, state="running", activity="busy")


def _terminal_decision(evidence: Evidence) -> Decision:
    state = evidence.terminal_state
    reason = (evidence.terminal_reason
              if evidence.terminal_reason is not None else evidence.reason)
    clear = whole_session_clear(evidence) or (
        state == "failed" and _rejection_clear(evidence, reason))
    activity = "clear" if clear else ("busy" if evidence.pending_background > 0 else "unknown")
    release = clear and not evidence.stale
    return Decision(state, reason, evidence.delivery, activity, release,
                    recheck=RECHECK_STOP if release else RECHECK_POLL)


def _await_input(evidence: Evidence, policy: DecisionPolicy) -> Decision:
    if evidence.input_unverified:
        return _missing_decision(evidence, policy, "input_unverified")
    if evidence.delivery not in ("accepted", "created_only", "unknown"):
        return _uncertain(evidence, evidence.reason)
    if policy.retry_budget_exhausted:
        return _uncertain(evidence, "input_unverified")
    retry = evidence.fresh_idle or evidence.transcript_missing
    if evidence.delivery == "accepted":
        return _decision(evidence, state="accepted", activity="busy",
                         recheck=RECHECK_MISSING if retry else RECHECK_POLL)
    retry = retry and evidence.terminal_state is None
    return _decision(evidence, state="uncertain", reason=evidence.reason, activity="unknown",
                     recheck=RECHECK_MISSING if retry else RECHECK_UNKNOWN)


def _finish_stop(evidence: Evidence, policy: DecisionPolicy, reason: str | None) -> Decision:
    """处理 fullyIdle 为真的 Stop。显式停止和执行失败可以先结算再等待会话释放。"""
    if reason not in KNOWN_STOP_REASONS:
        return _missing_decision(evidence, policy, "unknown_termination")
    if evidence.background_unknown:
        return _uncertain(evidence, "activity_unknown")
    if reason != "NO_TOOL_CALL":
        canceled = reason == "USER_CANCELED"
        run_incomplete = (evidence.run_state != "RUN_STATE_IDLE" if canceled
                          else evidence.upstream_active)
        if run_incomplete or not evidence.fresh_idle or evidence.transcript_incomplete:
            return _missing_decision(evidence, policy, "result_incomplete")
        clear = whole_session_clear(evidence)
        activity = "clear" if clear else ("busy" if evidence.pending_background > 0 else "unknown")
        return _decision(evidence, state="canceled" if canceled else "failed",
                         reason=reason, activity=activity, release=clear)

    ready = reply_ready(evidence)
    idle_tail = evidence.idle_confirmed and not evidence.transcript_incomplete
    if evidence.pending_background > 0:
        # 末尾已有回复但仍缺少通知全文时，按缺失记录复查，避免永久等待。
        if not (idle_tail and ready and evidence.result_incomplete):
            return _running(evidence)
    if not idle_tail or not ready:
        return _missing_decision(evidence, policy, "result_incomplete")
    clear = whole_session_clear(evidence)
    activity = "clear" if clear else "unknown"
    if evidence.sensitive_result:
        return _decision(evidence, state="uncertain", reason="sensitive_result",
                         activity=activity, release=clear,
                         recheck=RECHECK_STOP if clear else RECHECK_UNKNOWN)
    if evidence.result_incomplete:
        return _missing_decision(evidence, policy, "result_incomplete")
    return _decision(evidence, state="completed", reason=reason, activity=activity,
                     release=clear, candidate=evidence.reply_step)


def _confirm_cancel(evidence: Evidence, policy: DecisionPolicy, *, background: bool) -> Decision:
    if not policy.cancel_confirmed:
        return _decision(evidence, state="verifying", activity="busy", recheck=RECHECK_CANCEL)
    # 只停后台命令不能证明整轮取消，也不能把进度当作最终回复。
    if background:
        return _decision(evidence, state="uncertain", reason="background_canceled",
                         activity="clear", release=True)
    return _decision(evidence, state="canceled", reason="canceled_step",
                     activity="clear", release=True)


def _without_stop(evidence: Evidence, policy: DecisionPolicy) -> Decision:
    """无可用 Stop 时只有明确的取消步骤可以结算，单凭空闲不能交付。"""
    if evidence.background_unknown:
        return _uncertain(evidence, "activity_unknown")
    if evidence.pending_background > 0:
        return _running(evidence)
    canceled = (evidence.canceled_step is not None and evidence.input_step is not None
                and evidence.canceled_step > evidence.input_step
                and not evidence.canceled_continued)
    if canceled and evidence.transcript_incomplete:
        return _missing_decision(evidence, policy, "result_incomplete")
    if evidence.upstream_active:
        return _running(evidence)
    if canceled:
        if evidence.idle_confirmed:
            return _confirm_cancel(evidence, policy, background=False)
        if evidence.fresh_idle and evidence.terminal_state is None:
            return _missing_decision(evidence, policy, "missing_stop")
        return _decision(evidence, state="verifying", activity="unknown")
    if evidence.idle_confirmed:
        incomplete = (evidence.result_incomplete
                      or (evidence.reply_step is not None and not reply_ready(evidence)))
        reason = "result_incomplete" if incomplete else "missing_stop"
        return _missing_decision(evidence, policy, reason)
    return _decision(evidence, state="running",
                     activity="busy" if evidence.delivery == "accepted" else "unknown")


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
        return _terminal_decision(evidence)

    # 2. 未回执任务只积累证据，不提前结算或升级投递。
    if evidence.delivery is None or policy.receipt_pending:
        return Decision("dispatching", evidence.reason, None, "busy")

    # 3. 明确拒绝。
    if evidence.delivery == "rejected":
        reason = evidence.reason or "rejected"
        clear = _rejection_clear(evidence, reason)
        return Decision("failed", reason, evidence.delivery, "clear" if clear else "unknown",
                        clear, recheck=RECHECK_STOP if clear else RECHECK_POLL)

    # 4. 失联：保留在途状态与既有快照，不升级、不释放。
    if evidence.stale:
        state = evidence.current_state or evidence.reason or "uncertain"
        activity = "busy" if state == "dispatching" else "unknown"
        return Decision(state, evidence.reason, evidence.delivery, activity)

    # 5. 单一目标失效。
    if evidence.target_error:
        return _decision(evidence, state="uncertain", reason=evidence.target_error,
                         activity="unknown", release=True, blocked=True)

    # 6. 目标冲突禁止升级投递。插话后只判断整个会话能否再次续发。
    if evidence.target_mismatch:
        return _uncertain(evidence, "target_mismatch", blocked=True)
    if evidence.event_gap:
        return _uncertain(evidence, "event_gap")
    if evidence.history_changed:
        return _uncertain(evidence, "history_changed")
    if evidence.ambiguous_input:
        clear = whole_session_clear(evidence)
        busy = evidence.pending_background > 0 or evidence.upstream_active
        return _decision(evidence, state="uncertain", reason="ambiguous_input",
                         activity="clear" if clear else ("busy" if busy else "unknown"),
                         release=clear, recheck=RECHECK_STOP if clear else RECHECK_UNKNOWN)
    if evidence.resource_limit:
        return _uncertain(evidence, "resource_limit")

    # 7. 输入尚未核实。
    if evidence.input_step is None:
        return _await_input(evidence, policy)

    # 8. 需要用户输入。
    latest = evidence.stops[-1] if evidence.stops else None
    if policy.needs_input or (latest is not None and latest.reason in NEEDS_INPUT_REASONS):
        return _decision(evidence, state="needs_input", activity="busy")

    # 9. 后台仍有任务的 Stop 只能证明当时尚未结束。收到更新的证据后重新判断。
    if latest is not None and not latest.fully_idle:
        if not newer_evidence_after_stop(evidence, latest):
            return _running(evidence)
        latest = None

    # 10. 后台取消优先于普通完成，显式取消和失败仍遵从 Stop。
    if (evidence.background_canceled and (latest is None or latest.reason == "NO_TOOL_CALL")
            and (evidence.canceled_step is None or evidence.canceled_continued)):
        if evidence.background_unknown:
            return _uncertain(evidence, "activity_unknown")
        if evidence.pending_background or evidence.upstream_active:
            return _running(evidence)
        if (not evidence.idle_confirmed or evidence.transcript_incomplete
                or evidence.result_incomplete):
            return _missing_decision(evidence, policy, "activity_unknown")
        return _confirm_cancel(evidence, policy, background=True)

    if latest is not None:
        return _finish_stop(evidence, policy, latest.reason)
    return _without_stop(evidence, policy)
