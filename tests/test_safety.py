"""Unit tests for the pure cleanup safety decision."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.model import (  # noqa: E402
    CSI_STATE_ATTACHED,
    CSI_STATE_DETACHED,
    MOUNT_PHASE_STARTED,
    MOUNT_PHASE_WAITING,
    VA_STATE_ATTACHING,
)
from common.safety import (  # noqa: E402
    REASON_MOUNT_IN_PROGRESS,
    REASON_STORAGE_STILL_ATTACHED,
    REASON_STORAGE_TIMEOUT,
    REASON_UID_CHANGED,
    REASON_VA_MISSING,
    VERDICT_CLEARABLE,
    VERDICT_BLOCKED,
    InspectionEvidence,
    evaluate,
)


def base_evidence(**overrides) -> InspectionEvidence:
    ev = InspectionEvidence(
        va_name="va-old",
        va_found=True,
        va_uid="uid-1",
        va_resource_version="100",
        va_node="node-old",
        va_volume_handle="vol-1",
        captured_uid="uid-1",
        csi_reachable=True,
        csi_state=CSI_STATE_DETACHED,
        csi_node=None,
        mount_requests=[
            {"metadata": {"name": "mr-wait"}, "spec": {"nodeName": "node-new"},
             "status": {"phase": MOUNT_PHASE_WAITING}},
        ],
        volume_attachments=[
            {"metadata": {"name": "va-old"}, "spec": {"nodeName": "node-old"},
             "status": {"attachmentStatus": "attached", "attached": True}},
        ],
    )
    for key, value in overrides.items():
        setattr(ev, key, value)
    return ev


def test_all_clear_when_detached_and_only_waiting_requests():
    report = evaluate(base_evidence())
    assert report["verdict"] == VERDICT_CLEARABLE
    assert report["reasons"] == []
    assert report["counts"]["waiting_mounts"] == 1
    assert report["counts"]["active_mounts"] == 0


def test_storage_still_attached_blocks():
    report = evaluate(base_evidence(csi_state=CSI_STATE_ATTACHED, csi_node="node-old"))
    assert report["verdict"] == VERDICT_BLOCKED
    assert REASON_STORAGE_STILL_ATTACHED in report["reasons"]


def test_storage_timeout_blocks_even_if_other_checks_pass():
    ev = base_evidence(csi_reachable=False, csi_error="timeout",
                       csi_detail="timeout")
    report = evaluate(ev)
    assert report["verdict"] == VERDICT_BLOCKED
    assert report["reasons"] == [REASON_STORAGE_TIMEOUT]


def test_storage_error_blocks():
    ev = base_evidence(csi_reachable=False, csi_error="error", csi_detail="503")
    report = evaluate(ev)
    assert "storage_error" in report["reasons"]


def test_started_mount_blocks():
    ev = base_evidence(mount_requests=[
        {"metadata": {"name": "mr-race"}, "spec": {"nodeName": "node-old"},
         "status": {"phase": MOUNT_PHASE_STARTED}},
        {"metadata": {"name": "mr-wait"}, "spec": {"nodeName": "node-new"},
         "status": {"phase": MOUNT_PHASE_WAITING}},
    ])
    report = evaluate(ev)
    assert REASON_MOUNT_IN_PROGRESS in report["reasons"]
    assert report["counts"]["active_mounts"] == 1


def test_attaching_volume_attachment_blocks():
    ev = base_evidence(volume_attachments=[
        {"metadata": {"name": "va-old"}, "spec": {"nodeName": "node-old"},
         "status": {"attachmentStatus": VA_STATE_ATTACHING}},
    ])
    report = evaluate(ev)
    assert REASON_MOUNT_IN_PROGRESS in report["reasons"]
    assert report["counts"]["busy_volume_attachments"] == 1


def test_uid_change_blocks():
    ev = base_evidence(va_uid="uid-NEW", uid_changed=True)
    report = evaluate(ev)
    assert REASON_UID_CHANGED in report["reasons"]


def test_missing_va_blocks():
    ev = base_evidence(va_found=False, va_uid=None, captured_uid="uid-1")
    report = evaluate(ev)
    assert REASON_VA_MISSING in report["reasons"]


def test_multiple_races_collected():
    ev = base_evidence(
        csi_state=CSI_STATE_ATTACHED, csi_node="node-old",
        va_uid="uid-NEW", uid_changed=True,
        mount_requests=[{"metadata": {"name": "mr-x"}, "spec": {"nodeName": "n"},
                         "status": {"phase": MOUNT_PHASE_STARTED}}],
    )
    report = evaluate(ev)
    assert report["verdict"] == VERDICT_BLOCKED
    assert {
        REASON_STORAGE_STILL_ATTACHED,
        REASON_MOUNT_IN_PROGRESS,
        REASON_UID_CHANGED,
    } <= set(report["reasons"])
    assert len(report["reason_meta"]) == len(report["reasons"])
    assert all(meta["guidance"] for meta in report["reason_meta"])


def test_cleanup_guard_identity_comparison_semantics():
    # captured uid differs from the current read -> uid_changed must be set by
    # build_evidence (mirrors the cleanup endpoint's expected_uid check).
    from app.inspector import build_evidence  # noqa: E402

    va = {"metadata": {"uid": "uid-current", "resourceVersion": "101"},
          "spec": {"nodeName": "node-old", "source": {"csi": {"volumeHandle": "vol-1"}}}}
    ev = build_evidence(
        va_name="va-old", va=va,
        csi_data={"state": CSI_STATE_DETACHED, "node_id": None},
        csi_error=None, csi_detail="", mount_requests=[], vas=[],
        captured_uid="uid-captured",
    )
    assert ev.uid_changed is True
    assert evaluate(ev)["reasons"] == [REASON_UID_CHANGED]
