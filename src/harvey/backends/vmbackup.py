"""VM backup backend: Harvester's built-in Restic/Kopia VM backups (SUSE Virtualization v1.10+). PROTOTYPE.

This is Harvey's *universal tier*. It doesn't need storage-side replication: the source cluster backs the VM up
with Harvester's Restic or Kopia engine to an S3 bucket, the destination cluster reads the same bucket (same
backup target and repository password) and discovers the backups, and promotion restores the newest one.
It works for any Block-mode CSI volume the engines support (Ceph RBD, LVM, NetApp Trident, Portworx, ...),
including VMs whose disks sit on different storage, which no storage-native backend can replicate.

Recovery points are whole-VM backups (all disks frozen together through the guest agent), so an unplanned
failover restores one consistent point in time for the VM. The trade-offs: RPO is the backup interval, RTO is a
full restore of every disk, and reprotect is a full backup plus a full restore.

Data path (per protected VM):
  both clusters   Setting backup-target: same S3 endpoint + bucket, thirdPartyBackupEnabled=true, same
                  repository password; the destination needs refreshIntervalInSeconds > 0 (backup discovery)
  source          VirtualMachineBackup hv-<vm>-<site>-<tag>-<UTC stamp>, spec.type restic|kopia
                  CronJob harvey-vmbackup-<vm> (harvey-system) takes scheduled backups and prunes old ones.
                  Harvester can't schedule Restic/Kopia backups yet (harvester#12578); the CronJob is interim.
  destination     the same VirtualMachineBackup objects, discovered from the bucket (no PVCs until promotion)
  final sync      backup of the stopped VM, wait until the destination discovers it as ready (RPO 0)
  promote         VirtualMachineRestore of the newest backup into a staging VM (halted), then rebind each
                  restored PV to a PVC with the source claim name and delete the staging VM, so the replica
                  VM keeps the same claim names as the source
  reprotect       back up the new primary; the old primary's disks are replaced at the next promotion
  recovery point  the UTC stamp in the backup name (the destination's status.creationTime is the discovery time)

Config (`replication.vmbackup:`):
  type: kopia                  # restic | kopia
  interval_minutes: 60         # scheduled backups (0 = only protect/final-sync/manual backups)
  retain: 6                    # scheduled backups kept per VM and site
  scheduler_image: null        # image with kubectl for the CronJob (default rancher/harvester-upgrade:<server-version>)

Known limits (SUSE Virtualization v1.10.0-rc4):
  * Every backup reads the whole disk (no changed block tracking yet, harvester#11553).
  * NetApp Trident ontap-san backups stay not ready until ONTAP releases the temporary clone (harvester#12577).
  * VM volumes of type dataVolume are skipped by Harvester's backup (harvester#11861): Harvey refuses them.
"""

from __future__ import annotations

import datetime
import json
import re
import time
from typing import List, Optional, Tuple

from ..common import L_MANAGED, L_VM, ReplicationError, VolumeStatus, now_utc
from ..kube import KubeError
from . import register
from .base import StorageBackend

HV_NS = "harvester-system"
JOB_NS = "harvey-system"
API = "harvesterhci.io/v1beta1"
PREFIX = "hv"
STAMP = "%Y%m%d%H%M%S"
L_SITE = "harvey.io/site"
L_TAG = "harvey.io/backup-tag"
STAGE_SUFFIX = "-harvey-stage"
# drivers known to work with Harvester's Restic/Kopia engines (Block mode). Registered after the native
# backends, so NetApp/Portworx VMs still default to storage replication; force this backend per VM with the
# harvey.io/storage-backend=vmbackup annotation (or replication.backend) to use it for them.
DRIVERS = ("rbd.csi.ceph.com", "lvm.driver.harvesterhci.io", "csi.trident.netapp.io", "pxd.portworx.com",
           "csi.hpe.com", "csi.vsphere.vmware.com")


def _dns(s: str) -> str:
    return re.sub(r"[^a-z0-9-]", "-", s.lower()).strip("-")


@register
class VMBackupBackend(StorageBackend):
    name = "vmbackup"
    drivers = DRIVERS
    drop_annotation_prefixes = ("restore.harvesterhci.io/",)
    engine = "Harvester VM backup (Restic/Kopia)"

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.btype = str(self.settings.get("type", "kopia")).lower()
        if self.btype not in ("restic", "kopia"):
            raise ReplicationError(f"replication.vmbackup.type must be restic or kopia, not '{self.btype}'")
        self.interval = int(self.settings.get("interval_minutes", 60))
        self.retain = int(self.settings.get("retain", 6))
        self.scheduler_image = self.settings.get("scheduler_image")

    # ── backup target ────────────────────────────────────────────────────────
    def _target(self, cluster: str) -> dict:
        s = self.k[cluster].get("setting", None, "backup-target")
        if s is None:
            raise ReplicationError(f"{cluster}: Setting backup-target not found (is this SUSE Virtualization?)")
        try:
            v = json.loads(s.get("value") or "{}")
        except ValueError:
            v = {}
        conds = {c.get("type"): c for c in (s.get("status") or {}).get("conditions") or []}
        if v.get("type") != "s3" or not v.get("thirdPartyBackupEnabled"):
            raise ReplicationError(f"{cluster}: the backup target must be S3 with thirdPartyBackupEnabled=true for "
                                   f"Restic/Kopia backups (Settings > backup-target).")
        cfg = conds.get("configured") or {}
        if cfg.get("status") != "True":
            raise ReplicationError(f"{cluster}: backup target not configured: {cfg.get('message') or 'pending'}")
        return v

    def _check_targets(self, src: str, dst: str) -> str:
        a, b = self._target(src), self._target(dst)
        ka = (a.get("endpoint", "").rstrip("/"), a.get("bucketName"), a.get("bucketRegion"))
        kb = (b.get("endpoint", "").rstrip("/"), b.get("bucketName"), b.get("bucketRegion"))
        if ka != kb:
            raise ReplicationError(f"backup targets differ ({src}: {ka}, {dst}: {kb}). Both clusters must use the same "
                                   f"S3 endpoint, bucket and region, and the same repository password.")
        if int(b.get("refreshIntervalInSeconds") or 0) <= 0:
            raise ReplicationError(f"{dst}: backup-target refreshIntervalInSeconds is 0, so {dst} never discovers new "
                                   f"backups. Please set it (for example, 60).")
        return f"s3 {ka[0]}/{ka[1]}"

    # ── names and lookups ────────────────────────────────────────────────────
    def _bname(self, vm: str, site: str, tag: str, t: datetime.datetime) -> str:
        stamp = t.strftime(STAMP)
        head = _dns(f"{PREFIX}-{vm}-{site}-{tag}")[: 62 - len(stamp)].rstrip("-")
        return f"{head}-{stamp}"

    def _prefix(self, vm: str, site: Optional[str] = None) -> str:
        return _dns(f"{PREFIX}-{vm}-{site}-") if site else _dns(f"{PREFIX}-{vm}-")

    @staticmethod
    def _stamp(name: str) -> Optional[datetime.datetime]:
        m = re.search(r"-(\d{14})$", name)
        if not m:
            return None
        return datetime.datetime.strptime(m.group(1), STAMP).replace(tzinfo=datetime.timezone.utc)

    def _backups(self, cluster: str, ns: str, vm: str, site: Optional[str] = None,
                 ready_only: bool = True) -> List[dict]:
        """Harvey's backups of a VM on `cluster` (local or discovered), newest first."""
        pre = self._prefix(vm, site)
        out = []
        for b in self.k[cluster].list("vmbackup", ns):
            n = b["metadata"]["name"]
            if not n.startswith(pre) or ((b.get("spec") or {}).get("source") or {}).get("name") != vm:
                continue
            if b["metadata"].get("deletionTimestamp"):
                continue
            if ready_only and not (b.get("status") or {}).get("readyToUse"):
                continue
            if self._stamp(n) is None:
                continue
            out.append(b)
        out.sort(key=lambda b: self._stamp(b["metadata"]["name"]), reverse=True)
        return out

    def _newest(self, cluster: str, ns: str, vm: str, site: Optional[str] = None) -> Optional[dict]:
        bs = self._backups(cluster, ns, vm, site)
        return bs[0] if bs else None

    def check_vm_volumes(self, cluster: str, ns: str, vm: str):
        v = self.k[cluster].get("vm", ns, vm)
        if v is None:
            return
        dvs = [x["name"] for x in v["spec"]["template"]["spec"].get("volumes", []) if x.get("dataVolume")]
        if dvs:
            raise ReplicationError(f"{cluster}: VM {ns}/{vm} has dataVolume volumes ({', '.join(dvs)}). Harvester's VM "
                                   f"backup skips them silently (harvester#11861), so the replica would miss those "
                                   f"disks. Please convert them to persistentVolumeClaim volumes.")

    # ── backups ──────────────────────────────────────────────────────────────
    def backup_now(self, cluster: str, ns: str, vm: str, tag: str) -> dict:
        k = self.k[cluster]
        name = self._bname(vm, cluster, tag, now_utc())
        if k.get("vmbackup", ns, name) is None:
            k.create("vmbackup", ns, {
                "apiVersion": API, "kind": "VirtualMachineBackup",
                "metadata": {"name": name, "namespace": ns,
                             "labels": {L_MANAGED: "true", L_VM: vm, L_SITE: _dns(cluster), L_TAG: tag}},
                "spec": {"type": self.btype,
                         "source": {"apiGroup": "kubevirt.io", "kind": "VirtualMachine", "name": vm}}})
        t0, last_err = time.time(), None

        def ready():
            nonlocal last_err
            b = k.get("vmbackup", ns, name) or {}
            st = b.get("status") or {}
            msg = (st.get("error") or {}).get("message")
            if msg and msg != last_err:
                last_err = msg
                # v1.10.0-rc4 records transient update conflicts here while the jobs keep running (fixed by
                # harvester#12383), so log and keep waiting until the timeout
                self.log(f"  [yellow]{name}: {msg[:160]}[/yellow]")
            vols = st.get("volumeBackups") or []
            if vols and all(v.get("readyToUse") for v in vols) and not st.get("readyToUse") and \
                    time.time() - t0 > 300 and not getattr(self, "_warned_cleanup", False):
                self._warned_cleanup = True
                self.log(f"  [yellow]{name}: all volumes uploaded but the backup is not ready yet: Harvester is "
                         f"still deleting temporary snapshots. With NetApp ontap-san this can take hours "
                         f"(harvester#12577).[/yellow]")
            return bool(st.get("readyToUse"))

        k.wait_for(ready, self.timeouts["transfer"], interval=10, what=f"VM backup {ns}/{name}")
        return k.get("vmbackup", ns, name)

    def wait_visible(self, dst: str, ns: str, name: str):
        kd = self.k[dst]
        kd.wait_for(lambda: ((kd.get("vmbackup", ns, name) or {}).get("status") or {}).get("readyToUse"),
                    self.timeouts["transfer"], interval=10, what=f"{dst} to discover backup {ns}/{name}")

    # ── scheduled backups (interim until harvester#12578) ────────────────────
    def _cron_name(self, ns: str, vm: str) -> str:
        return _dns(f"harvey-vmbackup-{ns}-{vm}")[:52].rstrip("-")

    def _image(self, cluster: str) -> str:
        if self.scheduler_image:
            return self.scheduler_image
        ver = (self.k[cluster].get("setting", None, "server-version") or {}).get("value") or "v1.10.0"
        return f"rancher/harvester-upgrade:{ver}"

    def _schedule(self, cluster: str, ns: str, vm: str) -> Optional[str]:
        if self.interval <= 0:
            return None
        k = self.k[cluster]
        name = self._cron_name(ns, vm)
        if k.get("namespace", None, JOB_NS) is None:
            k.create("namespace", None, {"apiVersion": "v1", "kind": "Namespace",
                                         "metadata": {"name": JOB_NS, "labels": {L_MANAGED: "true"}}})
        sa = "harvey-vmbackup"
        if k.get("serviceaccount", JOB_NS, sa) is None:
            k.create("serviceaccount", JOB_NS, {"apiVersion": "v1", "kind": "ServiceAccount",
                                                "metadata": {"name": sa, "namespace": JOB_NS,
                                                             "labels": {L_MANAGED: "true"}}})
        role = {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole",
                "metadata": {"name": "harvey-vmbackup", "labels": {L_MANAGED: "true"}},
                "rules": [{"apiGroups": ["harvesterhci.io"], "resources": ["virtualmachinebackups"],
                           "verbs": ["get", "list", "create", "delete"]}]}
        if k.get("clusterrole", None, "harvey-vmbackup") is None:
            k.create("clusterrole", None, role)
        if k.get("clusterrolebinding", None, "harvey-vmbackup") is None:
            k.create("clusterrolebinding", None, {
                "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
                "metadata": {"name": "harvey-vmbackup", "labels": {L_MANAGED: "true"}},
                "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "harvey-vmbackup"},
                "subjects": [{"kind": "ServiceAccount", "name": sa, "namespace": JOB_NS}]})
        site = _dns(cluster)
        head = _dns(f"{PREFIX}-{vm}-{site}-sched")
        # create one backup per run, then keep the newest `retain` scheduled backups of this VM from this site
        script = (
            "set -eu\n"
            f"S=$(date -u +{STAMP}); N=$(echo '{head}' | cut -c1-$((62-14)) | sed 's/-*$//')-$S\n"
            "cat <<EOF | kubectl create -f -\n"
            f"apiVersion: {API}\nkind: VirtualMachineBackup\n"
            f"metadata:\n  name: $N\n  namespace: {ns}\n"
            f"  labels: {{{L_MANAGED}: \"true\", {L_VM}: \"{vm}\", {L_SITE}: \"{site}\", {L_TAG}: sched}}\n"
            f"spec:\n  type: {self.btype}\n  source: {{apiGroup: kubevirt.io, kind: VirtualMachine, name: {vm}}}\n"
            "EOF\n"
            f"kubectl -n {ns} get virtualmachinebackups.harvesterhci.io "
            f"-l '{L_VM}={vm},{L_SITE}={site},{L_TAG}=sched' -o name | sort -r | tail -n +{self.retain + 1} | "
            f"xargs -r kubectl -n {ns} delete --wait=false\n")
        body = {"apiVersion": "batch/v1", "kind": "CronJob",
                "metadata": {"name": name, "namespace": JOB_NS, "labels": {L_MANAGED: "true", L_VM: vm}},
                "spec": {"schedule": f"*/{self.interval} * * * *" if self.interval < 60
                         else f"0 */{max(1, self.interval // 60)} * * *",
                         "concurrencyPolicy": "Forbid", "successfulJobsHistoryLimit": 1, "failedJobsHistoryLimit": 3,
                         "jobTemplate": {"spec": {"backoffLimit": 1, "template": {"spec": {
                             "serviceAccountName": sa, "restartPolicy": "Never",
                             "containers": [{"name": "backup", "image": self._image(cluster),
                                             "command": ["/bin/sh", "-c", script]}]}}}}}}
        k.apply("cronjob", JOB_NS, body)
        return name

    def _unschedule(self, cluster: str, ns: str, vm: str) -> bool:
        k = self.k[cluster]
        name = self._cron_name(ns, vm)
        if k.get("cronjob", JOB_NS, name) is not None:
            k.delete("cronjob", JOB_NS, name)
            return True
        return False

    # ── protect ──────────────────────────────────────────────────────────────
    def protect(self, src: str, dst: str, ns: str, vm: str, claims: List[str], wait_init: bool) -> List[str]:
        self.check_claims(src, ns, claims)
        self.check_vm_volumes(src, ns, vm)
        tgt = self._check_targets(src, dst)
        out = [f"backup target: {tgt} ({self.btype})"]
        b = self._newest(src, ns, vm, src)
        if b is None:
            self.log(f"  {ns}/{vm}: first {self.btype} backup on {src} (reads every disk in full) ...")
            b = self.backup_now(src, ns, vm, "base")
            out.append(f"{src}: backup {b['metadata']['name']} ready")
        else:
            out.append(f"{src}: newest backup {b['metadata']['name']} reused")
        cron = self._schedule(src, ns, vm)
        if cron:
            out.append(f"{src}: cronjob {JOB_NS}/{cron} → {self.btype} backup every {self.interval} min, "
                       f"keeps {self.retain}")
        if wait_init:
            self.wait_visible(dst, ns, b["metadata"]["name"])
            out.append(f"{dst}: backup {b['metadata']['name']} discovered")
        return out

    def wait_initialized(self, src: str, dst: str, ns: str, vm: str, claims: List[str]):
        b = self._newest(src, ns, vm, src)
        if b is None:
            raise ReplicationError(f"{src}: no Harvey backup of {ns}/{vm} yet")
        self.wait_visible(dst, ns, b["metadata"]["name"])

    # ── status ───────────────────────────────────────────────────────────────
    def volume_status(self, primary: str, replica: str, ns: str, vm: str, claims: List[str]) -> List[VolumeStatus]:
        pb = self._newest(primary, ns, vm, primary)
        rb = self._newest(replica, ns, vm, primary) if replica in self.k else None
        sched = self.k[primary].get("cronjob", JOB_NS, self._cron_name(ns, vm)) is not None
        rows = []
        for c in claims:
            vs = VolumeStatus(claim=c)
            vs.src_handle = pb["metadata"]["name"] if pb else "-"
            vs.src_state = f"{self.btype}/{self.interval}m" if sched else "unscheduled"
            if rb is None:
                vs.dst_state, vs.healthy, vs.note = "-", False, f"no backup of {primary} discovered on {replica}"
                rows.append(vs)
                continue
            vs.dst_handle = rb["metadata"]["name"]
            vs.dst_state = "discovered"
            vs.recovery_point = self._stamp(rb["metadata"]["name"])
            vs.lag_s = int((now_utc() - vs.recovery_point).total_seconds()) if vs.recovery_point else None
            newest = pb["metadata"]["name"] if pb else ""
            vs.repl_state = "up to date" if newest == rb["metadata"]["name"] else "discovering"
            vs.transfer = "idle" if vs.repl_state == "up to date" else "pending"
            vs.healthy = bool(sched or self.interval <= 0) and vs.lag_s is not None and \
                (self.interval <= 0 or vs.lag_s < 3 * self.interval * 60)
            vs.note = "restore at promotion (full copy)"
            rows.append(vs)
        return rows

    # ── failover ─────────────────────────────────────────────────────────────
    def preflight(self, src: str, dst: str, ns: str, vm: str, claims: List[str], src_up: bool):
        self._target(dst)
        b = self._newest(dst, ns, vm, src)
        if b is None:
            raise ReplicationError(f"{dst}: no ready backup of {ns}/{vm} from {src} discovered. Is it protected, and "
                                   f"does {dst} use the same backup target?")
        have = {((v.get("persistentVolumeClaim") or {}).get("metadata") or {}).get("name")
                for v in (b.get("status") or {}).get("volumeBackups") or []}
        missing = [c for c in claims if c not in have]
        if missing:
            raise ReplicationError(f"{dst}: backup {b['metadata']['name']} has no copy of {', '.join(missing)}")

    def final_sync(self, src: str, dst: str, ns: str, vm: str, claims: List[str],
                   not_before: datetime.datetime) -> List[Tuple[str, int, float]]:
        t0 = time.time()
        self._unschedule(src, ns, vm)       # no scheduled backup may start after the final one
        b = self.backup_now(src, ns, vm, "final")
        stamp = self._stamp(b["metadata"]["name"])
        if stamp and stamp < not_before.replace(microsecond=0):
            raise ReplicationError(f"final backup {b['metadata']['name']} is older than the stop time")
        self.wait_visible(dst, ns, b["metadata"]["name"])
        secs = time.time() - t0
        return [(c, 0, secs) for c in claims]

    def recovery_point_age(self, src: str, dst: str, ns: str, vm: str, claims: List[str],
                           src_up: bool) -> Optional[int]:
        b = self._newest(dst, ns, vm, src)
        t = self._stamp(b["metadata"]["name"]) if b else None
        return int((now_utc() - t).total_seconds()) if t else None

    @staticmethod
    def _clean_vm(v: dict) -> dict:
        """A VM object without server-set fields, to recreate it after its disks were swapped."""
        meta = {k2: v["metadata"][k2] for k2 in ("name", "namespace", "labels", "annotations") if k2 in v["metadata"]}
        return {"apiVersion": v.get("apiVersion", "kubevirt.io/v1"), "kind": "VirtualMachine", "metadata": meta,
                "spec": v["spec"]}

    def _release(self, cluster: str, ns: str, claims: List[str]) -> Tuple[List[dict], List[str]]:
        """Replace a stale copy on the side being promoted: Harvester refuses to delete a PVC that a VM references,
        so save and delete every stopped VM that uses an existing claim, then delete the claims. Returns the saved
        VMs, which promote() recreates once the restored disks carry the claim names. Claims that don't exist
        yet (first failover) leave the replica VM alone."""
        k, out, saved = self.k[cluster], [], []
        stale = [c for c in claims if k.get("pvc", ns, c) is not None]
        if not stale:
            return saved, out
        for v in k.list("vm", ns):
            vols = v["spec"]["template"]["spec"].get("volumes", [])
            if not any((x.get("persistentVolumeClaim") or {}).get("claimName") in stale for x in vols):
                continue
            name = v["metadata"]["name"]
            status = (v.get("status") or {}).get("printableStatus")
            if status not in ("Stopped", "Halted", None):
                raise ReplicationError(f"{cluster}: VM {ns}/{name} is {status}. Please stop it first.")
            saved.append(self._clean_vm(v))
            k.delete("vm", ns, name, propagation="Orphan")
            k.wait_for(lambda: k.get("vm", ns, name) is None, self.timeouts["tmr"], what=f"VM {ns}/{name} removal")
            out.append(f"{cluster}: vm/{name} set aside while its disks are replaced")
        for c in stale:
            k.delete("pvc", ns, c)
            k.wait_for(lambda: k.get("pvc", ns, c) is None, self.timeouts["tmr"], what=f"pvc {c} removal")
            out.append(f"{cluster}: old pvc/{c} deleted")
        return saved, out

    def promote(self, src: str, dst: str, ns: str, vm: str, claims: List[str], src_up: bool, unplanned: bool):
        kd = self.k[dst]
        if src_up:
            try:
                self._unschedule(src, ns, vm)
            except (KubeError, ReplicationError):
                pass
        b = self._newest(dst, ns, vm, src)
        if b is None:
            raise ReplicationError(f"{dst}: no backup of {ns}/{vm} to restore")
        bname = b["metadata"]["name"]
        # map Harvester disk name -> source claim
        disk_claim = {v["volumeName"]: ((v.get("persistentVolumeClaim") or {}).get("metadata") or {}).get("name")
                      for v in (b.get("status") or {}).get("volumeBackups") or []}
        if all(((kd.get("pvc", ns, c) or {}).get("metadata", {}).get("labels") or {}).get("harvey.io/restored-from")
               == bname for c in claims):
            self.log(f"  {ns}/{vm}: claims already restored from {bname}")
            return
        saved_vms, lines = self._release(dst, ns, claims)
        for line in lines:
            self.log(f"  {line}")
        stage = _dns(f"{vm}{STAGE_SUFFIX}")[:63]
        rname = _dns(f"harvey-{vm}-{bname[-14:]}")[:63]
        if kd.get("vmrestore", ns, rname) is None:
            self.log(f"  {ns}/{vm}: restoring {bname} on {dst} (full copy of every disk) ...")
            kd.create("vmrestore", ns, {
                "apiVersion": API, "kind": "VirtualMachineRestore",
                "metadata": {"name": rname, "namespace": ns, "labels": {L_MANAGED: "true", L_VM: vm}},
                "spec": {"target": {"apiGroup": "kubevirt.io", "kind": "VirtualMachine", "name": stage},
                         "virtualMachineBackupName": bname, "virtualMachineBackupNamespace": ns,
                         "newVM": True, "deletionPolicy": "retain", "haltAfterRestore": True,
                         "keepMacAddress": True}})
        kd.wait_for(lambda: ((kd.get("vmrestore", ns, rname) or {}).get("status") or {}).get("complete"),
                    self.timeouts["transfer"], interval=10, what=f"restore {ns}/{rname}")
        restored = {r["volumeName"]: r["persistentVolumeClaimSpec"]["metadata"]["name"]
                    for r in kd.get("vmrestore", ns, rname)["status"]["restores"]}
        stage_vm = kd.get("vm", ns, stage)
        stage_secrets = set()
        for vol in ((stage_vm or {}).get("spec", {}).get("template", {}).get("spec", {}).get("volumes") or []):
            ci = vol.get("cloudInitNoCloud") or vol.get("cloudInitConfigDrive") or {}
            for key in ("secretRef", "networkDataSecretRef"):
                if (ci.get(key) or {}).get("name"):
                    stage_secrets.add(ci[key]["name"])
        # keep the PVs while the staging VM and its claims go away
        pvs = {}
        for disk, rpvc in restored.items():
            claim = disk_claim.get(disk)
            if claim not in claims:
                continue
            pvc = kd.get("pvc", ns, rpvc)
            pvname = pvc["spec"]["volumeName"]
            kd.merge_patch("pv", None, pvname, {"spec": {"persistentVolumeReclaimPolicy": "Retain"}})
            pvs[claim] = (rpvc, pvname, pvc)
        if stage_vm is not None:
            kd.delete("vm", ns, stage, propagation="Orphan")
            kd.wait_for(lambda: kd.get("vm", ns, stage) is None, self.timeouts["tmr"], what=f"VM {ns}/{stage} removal")
        for sname in stage_secrets:
            if sname.startswith(stage) and kd.get("secret", ns, sname) is not None:
                kd.delete("secret", ns, sname)
        for claim, (rpvc, pvname, pvc) in pvs.items():
            kd.delete("pvc", ns, rpvc)
            kd.wait_for(lambda: kd.get("pvc", ns, rpvc) is None, self.timeouts["tmr"], what=f"pvc {rpvc} removal")
            kd.merge_patch("pv", None, pvname, {"spec": {"claimRef": None}})
            kd.merge_patch("pv", None, pvname, {"spec": {"claimRef": {"apiVersion": "v1",
                                                                      "kind": "PersistentVolumeClaim",
                                                                      "namespace": ns, "name": claim}}})
            ann = {k2: v for k2, v in (pvc["metadata"].get("annotations") or {}).items()
                   if k2.startswith(("harvesterhci.io/imageId", "harvesterhci.io/owned-by"))}
            spec = {key: pvc["spec"][key] for key in ("accessModes", "volumeMode", "resources", "storageClassName")
                    if key in pvc["spec"]}
            kd.create("pvc", ns, {"apiVersion": "v1", "kind": "PersistentVolumeClaim",
                                  "metadata": {"name": claim, "namespace": ns, "annotations": ann,
                                               "labels": {L_MANAGED: "true", L_VM: vm,
                                                          "harvey.io/restored-from": bname}},
                                  "spec": dict(spec, volumeName=pvname)})
            kd.wait_for(lambda: ((kd.get("pvc", ns, claim) or {}).get("status") or {}).get("phase") == "Bound",
                        self.timeouts["tmr"], what=f"PVC {ns}/{claim} bound")
            kd.merge_patch("pv", None, pvname, {"spec": {"persistentVolumeReclaimPolicy": "Delete"}})
        for v in saved_vms:
            if kd.get("vm", ns, v["metadata"]["name"]) is None:
                kd.create("vm", ns, v)
                self.log(f"  {dst}: vm/{v['metadata']['name']} recreated on the restored disks")

    # ── reprotect / unprotect ────────────────────────────────────────────────
    def reprotect(self, new_src: str, new_dst: str, ns: str, vm: str, claims: List[str],
                  wait_init: bool) -> List[str]:
        self.check_claims(new_src, ns, claims)
        self.check_vm_volumes(new_src, ns, vm)
        tgt = self._check_targets(new_src, new_dst)
        out = [f"backup target: {tgt} ({self.btype})"]
        try:
            if self._unschedule(new_dst, ns, vm):
                out.append(f"{new_dst}: scheduled backups of the old primary stopped")
        except KubeError:
            pass
        self.log(f"  {ns}/{vm}: backup of the new primary on {new_src} ...")
        b = self.backup_now(new_src, ns, vm, "reprotect")
        out.append(f"{new_src}: backup {b['metadata']['name']} ready")
        cron = self._schedule(new_src, ns, vm)
        if cron:
            out.append(f"{new_src}: cronjob {JOB_NS}/{cron} → every {self.interval} min, keeps {self.retain}")
        if wait_init:
            self.wait_visible(new_dst, ns, b["metadata"]["name"])
            out.append(f"{new_dst}: backup discovered; its old disks are replaced at the next promotion")
        return out

    def unprotect(self, primary: str, replica: str, ns: str, vm: str, claims: List[str]) -> List[str]:
        if self._unschedule(primary, ns, vm):
            return [f"{primary}: scheduled backups stopped (existing backups kept)"]
        return []

    def delete_replica_volumes(self, replica: str, ns: str, claims: List[str]) -> List[str]:
        out = []
        for c in claims:
            if self.k[replica].get("pvc", ns, c) is not None:
                self.k[replica].delete("pvc", ns, c)
                out.append(f"{replica}: pvc/{c} deleted")
        return out
