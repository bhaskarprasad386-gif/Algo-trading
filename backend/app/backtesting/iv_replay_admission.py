"""Manual-only replay admission; detached evidence is not host attestation."""
from app.backtesting.iv_replay_job import digest

CONTRACT = "iv-manual-worker-preflight-admission-v1"
MAX_PROOF_BYTES = 2 * 1024 * 1024
TAPE_INCONSISTENCIES = ("expiry_before_session_frames", "regressed_spot_frames",
                        "conflicting_latest_spot_frames")


def saved_input_blockers(indices, symbols, *, receipt_required=False, receipts_met=False):
    blockers = [s+": no reconstructed causal spot/native CE/PE evidence" for s in symbols
                if not indices[s]["joint_minutes"]]
    if receipt_required and not receipts_met:
        blockers.append("strict native receipt verification incomplete")
    return blockers


def tape_input_blockers(diagnostics, symbols):
    blockers = []
    for s in symbols:
        row = diagnostics[s]
        if not row["native_pair_with_causal_spot_frames"]:
            blockers.append(s+": no causal spot and native CE/PE pair in a LIVE offered frame")
        for key in TAPE_INCONSISTENCIES:
            if row[key]:
                blockers.append(s+": inconsistent offered tape "+key)
    return blockers


def readiness(report, symbols, *, allow_partial, require_native_receipts):
    """Recompute policy from actual reader evidence, not a supplied ready flag."""
    mode = report["input_mode"]
    coverage = report["coverage"]
    receipts = report["native_receipt_verification"]
    if mode == "RECONSTRUCTED_SAMPLER_ROWS":
        fatal = saved_input_blockers(coverage["indices"], symbols,
                                    receipt_required=require_native_receipts,
                                    receipts_met=receipts["requirements_met"] is True)
    elif mode == "VERIFIED_EVALUATOR_TAPE":
        fatal = tape_input_blockers(coverage["diagnostics"], symbols)
        if require_native_receipts:
            fatal.append("strict native receipt verification unavailable for sealed tape")
    else:
        raise ValueError("unexpected replay input mode")
    errors = report["coverage_errors"]
    if not isinstance(errors, list) or any(not isinstance(e, str) for e in errors):
        raise ValueError("invalid preflight coverage errors")
    blockers = list(fatal)
    if errors and not allow_partial:
        blockers.append("historical coverage incomplete; explicit partial authorization required")
    projection = {"session_date": report["session_date"], "input_mode": mode,
                  "symbols": list(symbols), "coverage": coverage, "coverage_errors": errors,
                  "native_receipt_verification": receipts, "fatal_input_blockers": fatal,
                  "allow_partial": allow_partial, "require_native_receipts": require_native_receipts}
    return {"contract": CONTRACT,
            "status": "BLOCKED" if blockers else "ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION",
            "coverage_sha256": digest(projection), "fatal_input_blockers": fatal,
            "blockers": blockers, "allow_partial": allow_partial,
            "require_native_receipts": require_native_receipts,
            "authorizes_execution": False, "production_certified": False}


def enforce(args, report, symbols):
    gate = readiness(report, symbols, allow_partial=getattr(args, "allow_partial", False),
                     require_native_receipts=getattr(args, "require_native_receipts", False))
    report["execution_readiness"] = gate
    if args.execute:
        if gate["blockers"]:
            raise ValueError("; ".join(gate["blockers"]))
        expected = getattr(args, "approved_coverage_sha256", None)
        if expected is not None and gate["coverage_sha256"] != expected:
            raise ValueError("actual worker coverage differs from pinned manual preflight")
    return gate


def verify_proof(path, pin, *, plan, qualification_sha256):
    """Verify bounded prior preflight and recompute the exact evidence digest.

    Called only after actual worker isolation/qualification/input pins pass.
    The operator must choose and pin honest evidence; this is not a signature
    or permission to deploy, use live data, trade, or publish live alerts.
    """
    from app.backtesting.iv_replay_comparison import read_pinned, _strict_json, _validate_plan
    _validate_plan(plan)
    report = _strict_json(read_pinned(path, pin, MAX_PROOF_BYTES))
    if (not isinstance(report, dict) or report.get("status") != "PREFLIGHT_ONLY"
            or report.get("signals") != [] or report.get("runtime_parity") is not False
            or report.get("authorizes_execution") is not False
            or report.get("automatic_execution") is not False
            or type(report.get("telegram_sent")) is not int or report["telegram_sent"] != 0
            or type(report.get("live_orders")) is not int or report["live_orders"] != 0
            or "evaluation" in report
            or report.get("session_date") != plan["session_date"]
            or report.get("input_mode") != plan["input_mode"]
            or report.get("inputs") != plan["inputs"]
            or report.get("code_sha") != plan["code_sha"]
            or report.get("preflight_execution_plan") != plan
            or digest(report["preflight_execution_plan"]) != digest(plan)
            or report.get("preflight_job_id") != digest(plan)
            or report.get("preflight_qualification_sha256") != qualification_sha256):
        raise ValueError("pinned manual preflight does not match exact execution plan or qualification")
    gate = readiness(report, plan["symbols"], allow_partial=plan["allow_partial"],
                     require_native_receipts=plan["require_native_receipts"])
    if report.get("execution_readiness") != gate or gate["blockers"]:
        raise ValueError("pinned manual preflight evidence is blocked or inconsistent")
    return gate["coverage_sha256"]


def bind_job(job, coverage_sha256):
    """Retain approval across exact manual resume, including completed recovery."""
    existing = job.state.get("manual_preflight_coverage_sha256")
    if existing is not None:
        if existing != coverage_sha256:
            raise ValueError("manual resume preflight coverage differs from original job")
    else:
        if job.state["attempt"] != 0 or job.state["phase"] != "CREATED":
            raise ValueError("existing replay job lacks manual preflight binding")
        job.state["manual_preflight_coverage_sha256"] = coverage_sha256
        job.save()
