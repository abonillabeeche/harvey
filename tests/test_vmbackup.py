import datetime
import json

import pytest

from harvey.backends import backend_for_driver
from harvey.backends.vmbackup import VMBackupBackend
from harvey.common import ReplicationError

from test_backends import FakeKube, _pvc, _vm

NS = "demo"
TO = {"transfer": 5, "tmr": 5}


class K(FakeKube):
    def delete(self, kind, ns, name, propagation=None):
        super().delete(kind, ns, name)


def _target(endpoint="https://s3.example.com", bucket="b", region="us-east-1", enabled=True, refresh=60,
            configured="True"):
    return {"metadata": {"name": "backup-target"},
            "value": json.dumps({"type": "s3", "endpoint": endpoint, "bucketName": bucket, "bucketRegion": region,
                                 "thirdPartyBackupEnabled": enabled, "refreshIntervalInSeconds": refresh}),
            "status": {"conditions": [{"type": "configured", "status": configured}]}}


def _backup(name, vm="vm1", claims=("vm1-root",), ready=True):
    return {"metadata": {"name": name, "namespace": NS},
            "spec": {"type": "kopia", "source": {"name": vm}},
            "status": {"readyToUse": ready,
                       "volumeBackups": [{"volumeName": f"disk{i}", "readyToUse": ready,
                                          "persistentVolumeClaim": {"metadata": {"name": c}}}
                                         for i, c in enumerate(claims)]}}


def _be(clusters, **settings):
    return VMBackupBackend(clusters, settings, TO, log=lambda *_: None)


def test_ceph_and_lvm_default_to_vmbackup_but_native_backends_keep_theirs():
    assert backend_for_driver("rbd.csi.ceph.com") == "vmbackup"
    assert backend_for_driver("lvm.driver.harvesterhci.io") == "vmbackup"
    assert backend_for_driver("csi.trident.netapp.io") == "netapp"
    assert backend_for_driver("pxd.portworx.com") == "portworx"
    assert "csi.trident.netapp.io" in VMBackupBackend.drivers      # usable when forced per VM


def test_type_must_be_restic_or_kopia():
    with pytest.raises(ReplicationError, match="restic or kopia"):
        _be({}, type="backup")


def test_targets_must_match_and_destination_must_discover():
    a, b = K("a", [("setting", None, _target())]), K("b", [("setting", None, _target(bucket="other"))])
    with pytest.raises(ReplicationError, match="backup targets differ"):
        _be({"a": a, "b": b})._check_targets("a", "b")
    b = K("b", [("setting", None, _target(refresh=0))])
    with pytest.raises(ReplicationError, match="refreshIntervalInSeconds is 0"):
        _be({"a": a, "b": b})._check_targets("a", "b")
    b = K("b", [("setting", None, _target(enabled=False))])
    with pytest.raises(ReplicationError, match="thirdPartyBackupEnabled"):
        _be({"a": a, "b": b})._check_targets("a", "b")
    b = K("b", [("setting", None, _target())])
    assert _be({"a": a, "b": b})._check_targets("a", "b").startswith("s3 https://s3.example.com/b")


def test_backup_names_carry_site_and_utc_stamp():
    be = _be({})
    t = datetime.datetime(2026, 12, 8, 18, 6, 21, tzinfo=datetime.timezone.utc)
    n = be._bname("vm1", "DR", "final", t)
    assert n == "hv-vm1-dr-final-20261208180621" and len(n) <= 63
    assert be._stamp(n) == t
    long = be._bname("a" * 80, "site", "sched", t)
    assert len(long) <= 63 and long.endswith("-20261208180621")


def test_newest_ignores_other_vms_sites_and_unready():
    k = K("b", [("vmbackup", NS, _backup("hv-vm1-a-base-20261208100000")),
                ("vmbackup", NS, _backup("hv-vm1-a-sched-20261208120000")),
                ("vmbackup", NS, _backup("hv-vm1-a-sched-20261208130000", ready=False)),
                ("vmbackup", NS, _backup("hv-vm1-b-sched-20261208140000")),
                ("vmbackup", NS, _backup("hv-vm10-a-sched-20261208150000", vm="vm10"))])
    be = _be({"b": k})
    assert be._newest("b", NS, "vm1", "a")["metadata"]["name"] == "hv-vm1-a-sched-20261208120000"


def test_unplanned_rpo_uses_the_name_stamp_not_discovery_time():
    stamp = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=30)).strftime("%Y%m%d%H%M%S")
    k = K("b", [("vmbackup", NS, _backup(f"hv-vm1-a-sched-{stamp}"))])
    age = _be({"b": k}).recovery_point_age("a", "b", NS, "vm1", ["vm1-root"], src_up=False)
    assert 1790 <= age <= 1810


def test_preflight_needs_a_discovered_backup_with_every_claim():
    k = K("b", [("setting", None, _target())])
    be = _be({"b": k})
    with pytest.raises(ReplicationError, match="no ready backup"):
        be.preflight("a", "b", NS, "vm1", ["vm1-root"], True)
    k.create("vmbackup", NS, _backup("hv-vm1-a-base-20261208100000", claims=("vm1-root",)))
    with pytest.raises(ReplicationError, match="no copy of vm1-data"):
        be.preflight("a", "b", NS, "vm1", ["vm1-root", "vm1-data"], True)
    be.preflight("a", "b", NS, "vm1", ["vm1-root"], True)


def test_datavolume_disks_are_refused():
    vm = _vm(claims=("vm1-root",))
    vm["spec"]["template"]["spec"]["volumes"].append({"name": "d", "dataVolume": {"name": "vm1-dv"}})
    k = K("a", [("vm", NS, vm)])
    with pytest.raises(ReplicationError, match="harvester#11861"):
        _be({"a": k}).check_vm_volumes("a", NS, "vm1")


class RestoringKube(K):
    """Completes a VirtualMachineRestore on creation: a halted staging VM and restored PVCs/PVs."""

    def create(self, kind, ns, body):
        super().create(kind, ns, body)
        if kind == "vmrestore":
            stage = body["spec"]["target"]["name"]
            b = self.get("vmbackup", ns, body["spec"]["virtualMachineBackupName"])
            restores = []
            for vb in b["status"]["volumeBackups"]:
                rp = f"restore-x-{vb['volumeName']}"
                pv = f"pv-{vb['volumeName']}"
                super().create("pv", None, {"metadata": {"name": pv},
                                            "spec": {"csi": {"driver": "rbd.csi.ceph.com"},
                                                     "persistentVolumeReclaimPolicy": "Delete",
                                                     "claimRef": {"name": rp, "namespace": ns, "uid": "u1"}}})
                super().create("pvc", ns, {"metadata": {"name": rp, "namespace": ns,
                                                        "annotations": {"harvesterhci.io/imageId": "default/img"}},
                                           "spec": {"volumeName": pv, "accessModes": ["ReadWriteMany"],
                                                    "volumeMode": "Block", "storageClassName": "ceph-rbd",
                                                    "resources": {"requests": {"storage": "10Gi"}}},
                                           "status": {"phase": "Bound"}})
                restores.append({"volumeName": vb["volumeName"],
                                 "persistentVolumeClaimSpec": {"metadata": {"name": rp}}})
            stage_vm = _vm(ns, stage, claims=[r["persistentVolumeClaimSpec"]["metadata"]["name"] for r in restores])
            stage_vm["status"]["printableStatus"] = "Stopped"
            super().create("vm", ns, stage_vm)
            self.objs[(kind, ns, body["metadata"]["name"])]["status"] = {"complete": True, "restores": restores}
        if kind == "pvc" and body["spec"].get("volumeName") and "status" not in body:
            self.objs[(kind, ns, body["metadata"]["name"])]["status"] = {"phase": "Bound"}
        return body


def test_promote_restores_into_staging_and_rebinds_to_source_claim_names():
    k = RestoringKube("b", [("vmbackup", NS, _backup("hv-vm1-a-final-20261208180621", claims=("vm1-root", "vm1-data")))])
    be = _be({"b": k})
    be.promote("a", "b", NS, "vm1", ["vm1-root", "vm1-data"], src_up=False, unplanned=False)
    r = k.get("vmrestore", NS, "harvey-vm1-20261208180621")
    assert r["spec"]["newVM"] and r["spec"]["haltAfterRestore"] and r["spec"]["target"]["name"] == "vm1-harvey-stage"
    assert k.get("vm", NS, "vm1-harvey-stage") is None                     # staging VM removed
    for claim, disk in (("vm1-root", "disk0"), ("vm1-data", "disk1")):
        pvc = k.get("pvc", NS, claim)
        assert pvc["spec"]["volumeName"] == f"pv-{disk}"
        assert pvc["metadata"]["labels"]["harvey.io/restored-from"] == "hv-vm1-a-final-20261208180621"
        assert pvc["metadata"]["annotations"] == {"harvesterhci.io/imageId": "default/img"}
        assert k.get("pvc", NS, f"restore-x-{disk}") is None
        pv = k.get("pv", None, f"pv-{disk}")
        assert pv["spec"]["claimRef"] == {"apiVersion": "v1", "kind": "PersistentVolumeClaim", "namespace": NS,
                                          "name": claim}
        assert pv["spec"]["persistentVolumeReclaimPolicy"] == "Delete"
    # idempotent: a rerun finds the claims already restored from that backup
    be.promote("a", "b", NS, "vm1", ["vm1-root", "vm1-data"], src_up=False, unplanned=False)


def test_promote_replaces_a_stale_copy_and_its_stopped_vm():
    old_vm = _vm(NS, "vm1", claims=("vm1-root",))
    old_vm["status"]["printableStatus"] = "Stopped"
    k = RestoringKube("b", [("vmbackup", NS, _backup("hv-vm1-a-final-20261208180621")),
                            ("vm", NS, old_vm), ("pvc", NS, _pvc("vm1-root", NS, "old-pv"))])
    _be({"b": k}).promote("a", "b", NS, "vm1", ["vm1-root"], src_up=False, unplanned=False)
    vm = k.get("vm", NS, "vm1")                                            # set aside and recreated
    assert vm is not None and "status" not in vm
    assert k.get("pvc", NS, "vm1-root")["spec"]["volumeName"] == "pv-disk0"


def test_first_promote_keeps_the_replica_vm():
    replica = _vm(NS, "vm1", claims=("vm1-root",))
    replica["status"]["printableStatus"] = "Stopped"
    k = RestoringKube("b", [("vmbackup", NS, _backup("hv-vm1-a-final-20261208180621")), ("vm", NS, replica)])
    _be({"b": k}).promote("a", "b", NS, "vm1", ["vm1-root"], src_up=False, unplanned=False)
    assert k.get("vm", NS, "vm1")["status"]["printableStatus"] == "Stopped"   # untouched, the orchestrator starts it


def test_promote_refuses_to_replace_a_running_vm():
    k = RestoringKube("b", [("vmbackup", NS, _backup("hv-vm1-a-final-20261208180621")),
                            ("vm", NS, _vm(NS, "vm1", claims=("vm1-root",))),
                            ("pvc", NS, _pvc("vm1-root", NS, "old-pv"))])
    with pytest.raises(ReplicationError, match="is Running"):
        _be({"b": k}).promote("a", "b", NS, "vm1", ["vm1-root"], src_up=False, unplanned=False)
