# Client Endpoints Modernisation & FIO Target Layer Plan

**Status:** Implementation Plan  
**Owner:** Client Endpoints Sub-agent  
**Parent Contract:** [`docs/plans/BenchmarkModernisationPlan.md`](BenchmarkModernisationPlan.md) (specifically C2, C1, and C4)  
**Related Plans:** [`docs/plans/RemoteExecutorPlan.md`](RemoteExecutorPlan.md), [`docs/plans/FioConsolidationPlan.md`](FioConsolidationPlan.md)  

---
> **Reconciliation notice.** [`BenchmarkModernisationPlan.md`](BenchmarkModernisationPlan.md) Section 4 (R1 to R17)
> is binding and overrides anything below that conflicts with it. Step numbers CE1a, CE1b and CE2 to CE7 correspond to
> "Step 1" to "Step 7" below, with Step 1 split in two. The points that change this plan:
>
> - **Split Step 1 (R7).** CE1a is `endpoint_types.py` only, with no dependency on the remote layer, so the FIO
>   command work can start. CE1b is the `ClientEndpoints` ABC, which needs RE1.
> - **Lifetime (R3, OQ-3).** Removing `ce_objects` is not enough. Today the module-level cache is what stops every
>   benchmark instance re-running `rmpool`/`mkpool`; `cbt.py` rebuilds benchmark instances every iteration and for
>   every parameter permutation. Add a run-scoped `EndpointRegistry` (`client_endpoints/registry.py`) owned by
>   `cbt.py`. Statements below that the endpoints are "owned by the benchmark instance" are superseded.
> - **Per-client templates (R4).** An `Endpoint` describes target `n` on every client. `get_endpoints_for_count(n)`
>   returns the first `n` templates. Host-specific names keep the existing remote host token. The `.shell_token`
>   property and "explicit per-host names" statements are narrowed accordingly (OQ-5).
> - **`provision()` is additive and idempotent (R8).** The "dynamic expansion" path must not call a method that
>   removes and recreates the pool. Growing from 4 to 8 creates images 4 to 7 only.
> - **Teardown (R10, OQ-4, decided).** `cbt.py` calls `cleanup()` right after `prefill()` and before any run, so
>   teardown cannot hook there. Teardown runs from a new end-of-run `EndpointRegistry.finalize(success)` hook called
>   from a `finally` in `cbt.py`. On success it removes only the objects this run created; after a failure it removes
>   nothing and logs what was left behind; with `use_existing_volumes: true` nothing is owned, so nothing is removed.
>   `teardown: false` is an opt-out. Full rules: master plan C4.
> - **`size_mb` (R5)** is added to `Endpoint`. `procs_per_endpoint` is not.
> - **`benchmark/fio.py` (R13).** CE6 covers `hsbench` only. `fio.py` is rewritten by FIO4.
> - **Client read-ahead.** `client_ra` moves into the block-backed drivers (`rbd-kernel`, `kvm-block`, `raw-block`).
> - **Typing (R14).** `cluster.*`, `common` and `settings` stay untyped for now. Use the existing narrow
>   `# type: ignore[no-untyped-call]` convention. Do not add override entries.
> - **Block devices (R17).** Warn, naming the devices, before any `mkfs`.
>
> **Second review pass:** [`BenchmarkModernisationPlan.md`](BenchmarkModernisationPlan.md) Section 9 (P1 to P22) also
> binds this plan. Those that change it: P1 (guarded, once-only `mkfs`; idempotent `mount()`; no `rm -rf` in teardown),
> P5 (config-key mapping table, `use_existing_volumes` issues no pool or image changes, warn before `rmpool`),
> P6 (secrets excluded from repr), P15 (new step **CE4b**: `client_endpoints/registry.py`, `finalize()`, invalidation on
> cluster re-initialisation; CE5 precedes FIO5), P16 (`create_recovery_image()` stays in the `ClientEndpoints`
> contract), P17 (no `shell_token`; teardown does not kill fio, the benchmark's `cleanup()` does), P18 (`shlex.quote`
> and safe-name validation), P21 (`kvm-block` yields `n` file endpoints inside the mount). The `Endpoint` snippet in
> 4.2.1 and `BlockClientEndpoints.__init__` in 4.2.3 have been corrected. Remaining references to `shell_token` in the
> text below are superseded.



## 1. Executive Summary & Goals

CBT's `client_endpoints` package is responsible for provisioning, mounting, and describing target storage resources (Ceph pools, RBD images, kernel mappings, CephFS filesystems, RGW S3 buckets/credentials, and block devices) for client-side benchmark exercisers such as FIO and hsbench.

Historically, `client_endpoints` evolved alongside Ceph-specific drivers but suffered from key architectural limitations:
1. **Untyped & pdsh-coupled:** Entirely untyped legacy code using `common.pdsh` and string-scraping on remote outputs.
2. **Global cached singletons:** A module-level global cache (`ce_objects = {}`) prevented clean multi-iteration benchmarks, unit testing, and dynamic sweeps.
3. **Fixed endpoint counts:** Targets were created once during `initialize()` with a static `endpoints_per_client`, breaking modern Workload sweeps across `volumes_per_client`.
4. **No teardown:** `umount()` and `remove()` methods were empty stubs, leaking mapped block devices, loopback LUNs, and mounts.
5. **Disconnected FIO implementations:** The FIO family (`librbdfio`, `rbdfio`, `kvmrbdfio`, `rawfio`) bypassed `client_endpoints` with duplicate, inline provisioning logic.

This plan modernises `client_endpoints` into a **strictly typed, transport-agnostic target strategy layer** satisfying Contract C2:
- Strongly typed `Endpoint` frozen dataclass hierarchy and `EndpointKind` enum.
- Clean `ClientEndpoints` ABC with injected [`RemoteExecutor`](../../remote/remote_executor.py) (Contract C1) and zero `common.pdsh` imports.
- Explicit lifecycle management (`create`, `mount`, `teardown`, `get_endpoints_for_count`).
- New native drivers for pre-existing VM block devices and raw devices (`KvmBlockClientEndpoints`, `RawBlockClientEndpoints`).
- Clean separation between target provisioning (owned by endpoints) and benchmark execution/prefill (owned by benchmark command layer).
- 100% backwards compatibility for existing user YAML (both standalone `client_endpoints:` sections and inline legacy benchmark configs).
- Complete removal from the `pyproject.toml` mypy override strata.

---

## 2. Current-State Analysis of Drivers & Consumers

### 2.1 Driver-by-Driver Inventory

| Driver | Module | `create()` Action | `mount()` Action | `umount()` / `remove()` | Return Endpoints & `endpoint_type` | Consumers | Existing Bugs & Quirks |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`librbd`** | [`librbd_client_endpoints.py`](../../client_endpoints/librbd_client_endpoints.py) | Calls `create_rbd()`: creates pool and RBD images (`<node>-<ep_num>`) on head node via `rbd create`. | Does **not** mount. Appends ``"<pool>/`hostname -f`-<ep_num>"`` to `self.endpoints`. | Stubs (`pass`) | `endpoint_type = "rbd"`, list of pool/image strings. | [`benchmark/fio.py`](../../benchmark/fio.py) | Embeds shell backticks `` `hostname -f` `` in endpoint strings; hardcodes pool name `cbt-librbd`. |
| **`rbd-kernel`** | [`rbdkernel_client_endpoints.py`](../../client_endpoints/rbdkernel_client_endpoints.py) | Calls `create_rbd()`. Sets `disabled_features` default to `'deep-flatten,fast-diff,object-map'`. | Calls `mount_rbd()`: maps via `sudo rbd map`, formats `mkfs.xfs`, mounts on `<mnt_dir>/cbt-rbd-kernel/<ep_num>`. | Stubs (`pass`) | `endpoint_type = "directory"`, list of directory paths. | [`benchmark/fio.py`](../../benchmark/fio.py) | Device unmap (`rbd unmap`) and directory unmount never called; parses stdout via `.rpartition(": ")[2]`. |
| **`rbd-nbd`** | [`rbdnbd_client_endpoints.py`](../../client_endpoints/rbdnbd_client_endpoints.py) | Calls `create_rbd()`. | Calls `mount_rbd()`: maps via `sudo rbd-nbd map`, formats `mkfs.xfs`, mounts directory. | Stubs (`pass`) | `endpoint_type = "directory"`, list of directory paths. | [`benchmark/fio.py`](../../benchmark/fio.py) | `rbd-nbd unmap` never called; leaks NBD device attachments. |
| **`rbd-fuse`** | [`rbdfuse_client_endpoints.py`](../../client_endpoints/rbdfuse_client_endpoints.py) | Calls `create_rbd()`. | Calls `mount_rbd()`: spawns `rbd-fuse` daemon on pool, then attempts `mkfs.xfs` on image file. | Stubs (`pass`) | `endpoint_type = "directory"`, list of directory paths. | [`benchmark/fio.py`](../../benchmark/fio.py) | **Syntax Bug:** Constructor is named `def _init__(self, config, cluster)` (missing leading underscore), breaking initialisation. |
| **`rbd-tcmu`** | [`rbdtcmu_client_endpoints.py`](../../client_endpoints/rbdtcmu_client_endpoints.py) | Calls `create_rbd()`. | Calls `mount_rbd()`: configures `targetcli` user:rbd backstore and loopback LUN, formats XFS, mounts. | Stubs (`pass`) | `endpoint_type = "directory"`, list of directory paths. | [`benchmark/fio.py`](../../benchmark/fio.py) | Leaks kernel TCMU target config and LUNs on completion. |
| **`cephfs-kernel`** | [`cephfskernel_client_endpoints.py`](../../client_endpoints/cephfskernel_client_endpoints.py) | Calls `create_fs()`: creates metadata/data pools and CephFS volume via `ceph fs new`. | Calls `mount_fs()`: mounts via `mount.ceph` with `client_secret` and `mds_namespace`. | Stubs (`pass`) | `endpoint_type = "directory"`, list of directory paths. | [`benchmark/fio.py`](../../benchmark/fio.py) | Contains arbitrary `time.sleep(1)` workaround for mount race conditions. |
| **`cephfs-fuse`** | [`cephfsfuse_client_endpoints.py`](../../client_endpoints/cephfsfuse_client_endpoints.py) | Calls `create_fs()`. | Calls `mount_fs()`: mounts via `ceph-fuse` daemon with `--client_mds_namespace`. | Stubs (`pass`) | `endpoint_type = "directory"`, list of directory paths. | [`benchmark/fio.py`](../../benchmark/fio.py) | FUSE daemon not terminated on benchmark teardown. |
| **`s3`** | [`rgws3_client_endpoints.py`](../../client_endpoints/rgws3_client_endpoints.py) | Creates RGW S3 user via `cluster.add_s3_user(user, access_key, secret_key)`. | Appends `{"url": url, "access_key": ..., "secret_key": ...}` dicts to `self.endpoints`. | Stubs (`pass`) | `endpoint_type = "s3"`, list of credential dicts. | [`benchmark/hsbench.py`](../../benchmark/hsbench.py) | Endpoint list contains raw dictionaries instead of structured types; untyped interaction. |

---

### 2.2 Consumers Analysis

1. **[`benchmark/fio.py`](../../benchmark/fio.py:76):**
   - Instantiates endpoints via `client_endpoints_factory.get(self.cluster, self.client_endpoints)`.
   - Inspects `endpoint_type`:
     - If `"directory"`: builds FIO jobs as `--name=<dir>/`hostname -f`-<ep_num>-<proc_num>`.
     - If `"rbd"`: splits string `<pool>/<rbdname>`, adds `--ioengine=rbd --clientname=admin --pool=<pool> --rbdname=<rbdname> --invalidate=0`.
   - **Bug (Size check KB/MB mismatch):** Line 93 compares `aggregate_size = numjobs * procs_per_endpoint * size` (where `size` is in MB, e.g. 4096) with `endpoint_size` (also in MB, e.g. 4096). The error message says: `"Aggregate fio data size (%dKB) exceeds end_point size (%dKB)!"` despite both values being in MB.
2. **[`benchmark/hsbench.py`](../../benchmark/hsbench.py:60):**
   - Retrieves endpoints via factory, checks `endpoint_type == "s3"`, and extracts `secret_key`, `access_key`, and `url` from dictionary elements in `self.endpoints`.
3. **Legacy FIO Modules ([`librbdfio.py`](../../benchmark/librbdfio.py), [`rbdfio.py`](../../benchmark/rbdfio.py), [`kvmrbdfio.py`](../../benchmark/kvmrbdfio.py), [`rawfio.py`](../../benchmark/rawfio.py)):**
   - Completely bypass `client_endpoints`.
   - Duplicate `rmpool`, `mkpool`, `mkimage`, `mkfs.xfs`, `mount`, and `/dev/vd*` device scanning inside their own benchmark initialisation methods.

---

## 3. Evaluation of Ten Disadvantages & Concrete Solutions

| # | Disadvantage / Challenge | Root Cause in Current Code | Concrete Design Resolution |
| :--- | :--- | :--- | :--- |
| **1** | **Untyped / pdsh-based** | `client_endpoints/` has no type hints and imports `common.pdsh` directly. `client_endpoints_factory` is in `pyproject.toml` `ignore_errors = true`. | Complete typing across package. Inject `RemoteExecutor` (Contract C1) into `ClientEndpoints.__init__`. Remove from all mypy overrides. |
| **2** | **Fixed target count vs sweepable `volumes_per_client`** | `initialize()` creates a static `endpoints_per_client` list. Workload sweeps (e.g. `volumes_per_client: [1, 2, 4, 8]`) fail if only 1 endpoint was created. | Introduce `provision(max_count: int)` and `get_endpoints_for_count(count: int) -> Sequence[Endpoint]`. Benchmark calculates maximum required targets across all sweeps and provisions once, then slices active endpoints per run cell. |
| **3** | **Assumes identical clients & shell-backticks** | Endpoints are formatted as single strings with `` `hostname -f` `` embedded for pdsh broadcast expansion. | Model targets as typed `Endpoint` dataclasses with explicit resolved client hostnames in Python. Retain a `.shell_token` property for cases requiring remote shell expansion. |
| **4** | **Not a drop-in for `librbdfio` inline keys** | `librbdfio` has `use_existing_volumes`, `rbdname`, `poolname`, `vol_size`, `prefill:` block, idle monitoring, and PG autoscaler wait. | Map inline YAML keys to endpoint options (`pool_name`, `vol_size`, `use_existing_volumes`). **Separation of concerns:** Endpoints own target provisioning and pool lifecycle; Benchmark owns idle monitoring, PG autoscaler checks, and prefill FIO job execution. |
| **5** | **No real teardown** | `umount()` and `remove()` are `pass` stubs. Mappings and mounts leak. | Implement concrete `teardown()` on all drivers: unmount filesystems (`umount`), unmap RBD/NBD/TCMU devices, terminate FUSE processes, and remove only the pools and images this run created (never when `use_existing_volumes` is set, never after a failed run; master plan C4). |
| **6** | **Global cached singletons** | `ce_objects = {}` in `client_endpoints_factory.py` caches objects by `f"{cluster}-{name}"`. | Eliminate `ce_objects`. Factory creates fresh instances owned directly by the benchmark instance. |
| **7** | **Ceph-only factory** | `client_endpoints_factory.get()` requires `isinstance(cluster, Ceph)` and returns `None` otherwise. | `ClientEndpoints` base class is decoupled from `Ceph`. Non-Ceph drivers (`KvmBlock`, `RawBlock`, `Directory`) accept `cluster: Optional[Any] = None`. Factory uses a pluggable driver registry. |
| **8** | **No fit for `kvmrbdfio` / `rawfio` block devices** | Pre-existing `/dev/vd*` devices inside VMs/containers have no driver representation in `client_endpoints`. | Add `KvmBlockClientEndpoints` (formats and mounts `/dev/vd*`) and `RawBlockClientEndpoints` (direct `/dev/vd*` character/block targets). |
| **9** | **Size check KB/MB inconsistency** | `Fio.create_endpoints` compares MB vs MB but formats error string with `"KB"`. | Unify all size calculations with typed byte/megabyte representations and explicit `"MB"` error formatting. |
| **10** | **Extra YAML section for users** | Legacy FIO users specify all configuration inline under `benchmarks.librbdfio:` without a `client_endpoints:` section. | Retain full YAML backwards compatibility: if no `client_endpoints:` section is specified, the benchmark automatically generates an inline `ClientEndpoints` configuration from legacy keys. |

---

## 4. Target Architecture & Design (Contract C2)

### 4.1 Class Hierarchy and Module Structure

```mermaid
classDiagram
    class EndpointKind {
        <<enumeration>>
        DIRECTORY
        RBD
        BLOCK_DEVICE
        FILE
        S3
    }

    class Endpoint {
        <<dataclass, frozen>>
        +EndpointKind kind
        +str identifier
        +Optional~str~ path
        +Optional~str~ pool
        +Optional~str~ image
        +Optional~str~ device
        +Optional~str~ url
        +Optional~str~ access_key
        +Optional~str~ secret_key
        +shell_token() str
    }

    class ClientEndpoints {
        <<abstract>>
        #dict config
        #Optional~Any~ cluster
        #RemoteExecutor _remote
        #list~Endpoint~ _endpoints
        #bool _initialized
        +int endpoints_per_client
        +int endpoint_size
        +str driver
        +initialize() Sequence~Endpoint~
        +provision(max_count: int)* void
        +mount()* Sequence~Endpoint~
        +teardown()* void
        +get_endpoints_for_count(count: int) Sequence~Endpoint~
    }

    class CephClientEndpoints {
        <<abstract>>
        #str ceph_cmd
        #str rbd_cmd
        #str tmp_conf
        #str pool_profile
        #str data_pool_profile
        +create_rbd(pool: str, count: int) void
        +create_fs(name: str) void
        +mount_rbd(count: int) Sequence~Endpoint~
        +mount_fs(count: int) Sequence~Endpoint~
    }

    class LibrbdClientEndpoints {
        +provision(max_count: int) void
        +mount() Sequence~Endpoint~
        +teardown() void
    }

    class RbdKernelClientEndpoints {
        +provision(max_count: int) void
        +mount() Sequence~Endpoint~
        +teardown() void
    }

    class RgwS3ClientEndpoints {
        +provision(max_count: int) void
        +mount() Sequence~Endpoint~
        +teardown() void
    }

    class BlockClientEndpoints {
        <<abstract>>
        #list~str~ block_devices
    }

    class RawBlockClientEndpoints {
        +provision(max_count: int) void
        +mount() Sequence~Endpoint~
        +teardown() void
    }

    class KvmBlockClientEndpoints {
        +provision(max_count: int) void
        +mount() Sequence~Endpoint~
        +teardown() void
    }

    Endpoint --> EndpointKind
    ClientEndpoints ..> Endpoint : produces
    ClientEndpoints <|-- CephClientEndpoints
    ClientEndpoints <|-- BlockClientEndpoints
    CephClientEndpoints <|-- LibrbdClientEndpoints
    CephClientEndpoints <|-- RbdKernelClientEndpoints
    CephClientEndpoints <|-- RgwS3ClientEndpoints
    BlockClientEndpoints <|-- RawBlockClientEndpoints
    BlockClientEndpoints <|-- KvmBlockClientEndpoints
```

---

### 4.2 Detailed Interface Specifications

#### 4.2.1 `Endpoint` and `EndpointKind` ([`client_endpoints/endpoint_types.py`](../../client_endpoints/endpoint_types.py))

```python
"""Typed representation of storage endpoints."""

from dataclasses import dataclass
from enum import Enum
from typing import Optional


class EndpointKind(str, Enum):
    """Storage endpoint target category."""

    DIRECTORY = "directory"
    RBD = "rbd"
    BLOCK_DEVICE = "block_device"
    FILE = "file"
    S3 = "s3"


@dataclass(frozen=True)
class Endpoint:
    """Immutable descriptor for a single I/O target.

    Attributes:
        kind: Target kind (directory, rbd, block_device, file, s3).
        identifier: Logical endpoint name (e.g. 'cbt-librbd-client01-0').
        path: Directory or file path for filesystem targets.
        pool: Ceph pool name for RBD targets.
        image: RBD image name for RBD targets.
        device: Block device path (e.g. '/dev/vdb', '/dev/rbd0').
        url: S3 Gateway endpoint URL.
        access_key: S3 access key credential (excluded from repr, master plan P6).
        secret_key: S3 secret key credential (excluded from repr, master plan P6).
        size_mb: Target size in MB, used by the size check (master plan R5).

    An Endpoint is a per-client template: target ``n`` on every client. Host-specific parts keep the remote
    host token (master plan R4). There is no ``shell_token`` property (master plan P17); consumers read
    ``pool``/``image``/``path``/``device`` directly.
    """

    kind: EndpointKind
    identifier: str
    path: Optional[str] = None
    pool: Optional[str] = None
    image: Optional[str] = None
    device: Optional[str] = None
    url: Optional[str] = None
    access_key: Optional[str] = field(default=None, repr=False)
    secret_key: Optional[str] = field(default=None, repr=False)
    size_mb: Optional[int] = None
```

---

#### 4.2.2 `ClientEndpoints` Base Class ([`client_endpoints/client_endpoints.py`](../../client_endpoints/client_endpoints.py))

```python
"""Base class for storage client endpoints."""

from abc import ABC, abstractmethod
from typing import Any, Optional, Sequence

from client_endpoints.endpoint_types import Endpoint, EndpointKind
from remote import RemoteExecutor, get_executor


class ClientEndpoints(ABC):
    """Abstract base class for storage target provisioning and lifecycle."""

    def __init__(
        self,
        config: dict[str, Any],
        cluster: Optional[Any] = None,
        remote: Optional[RemoteExecutor] = None,
    ) -> None:
        self.config = config
        self.cluster = cluster
        self._remote: RemoteExecutor = remote or get_executor()
        self.driver: str = str(config.get("driver", "generic"))
        self.name: str = str(config.get("name", f"cbt-{self.driver}"))
        self.endpoint_size: int = int(config.get("endpoint_size", config.get("vol_size", 4096)))
        self.endpoints_per_client: int = int(config.get("endpoints_per_client", config.get("volumes_per_client", 1)))
        self._endpoints: list[Endpoint] = []
        self._initialized: bool = False

    @property
    def initialized(self) -> bool:
        """Return True if endpoints have been provisioned and mounted."""
        return self._initialized

    @property
    def endpoints(self) -> Sequence[Endpoint]:
        """Return full list of provisioned endpoints."""
        return self._endpoints

    @abstractmethod
    def provision(self, max_count: int) -> None:
        """Provision underlying storage resources up to max_count per client."""

    @abstractmethod
    def mount(self) -> Sequence[Endpoint]:
        """Mount, map, or activate storage targets for client I/O."""

    @abstractmethod
    def teardown(self) -> None:
        """Unmount filesystems, unmap devices, and remove only objects this run created.

        Called by ``EndpointRegistry.finalize(success)`` after a successful run only (master plan C4). Must never
        remove a pool, image or mount that already existed, and is a no-op when ``use_existing_volumes`` is set.
        """

    def initialize(self, max_count: Optional[int] = None) -> Sequence[Endpoint]:
        """Provision and mount endpoints."""
        if not self._initialized:
            target_count = max_count or self.endpoints_per_client
            self.provision(target_count)
            self._endpoints = list(self.mount())
            self._initialized = True
        return self._endpoints

    def get_endpoints_for_count(self, count: int) -> Sequence[Endpoint]:
        """Return active endpoint slice for a specific workload volume count."""
        if not self._initialized:
            self.initialize(max_count=count)
        if count > len(self._endpoints):
            # Dynamic expansion if workload requests more volumes than initial count
            self.provision(count)
            self._endpoints = list(self.mount())
        return self._endpoints[:count]
```

---

#### 4.2.3 New Block Device Drivers ([`client_endpoints/block_client_endpoints.py`](../../client_endpoints/block_client_endpoints.py))

```python
"""Client endpoint drivers for pre-existing and raw block devices."""

import os
from typing import Any, Optional, Sequence

from client_endpoints.client_endpoints import ClientEndpoints
from client_endpoints.endpoint_types import Endpoint, EndpointKind
from remote import CommandSpec, RemoteExecutor
import settings


class BlockClientEndpoints(ClientEndpoints):
    """Base class for block-device-backed client endpoints."""

    def __init__(
        self, config: dict[str, Any], cluster: Optional[Any] = None, remote: Optional[RemoteExecutor] = None
    ) -> None:
        super().__init__(config=config, cluster=cluster, remote=remote)
        device_str = str(config.get("block_devices", "/dev/vdb"))
        self.block_devices: list[str] = [d.strip() for d in device_str.split(",") if d.strip()]

    def provision(self, max_count: int) -> None:
        """Block devices exist pre-provisioned in client environment."""


class RawBlockClientEndpoints(BlockClientEndpoints):
    """Direct raw block device endpoints (replaces rawfio provisioning)."""

    def mount(self) -> Sequence[Endpoint]:
        endpoints: list[Endpoint] = []
        for i, dev in enumerate(self.block_devices):
            ep = Endpoint(
                kind=EndpointKind.BLOCK_DEVICE,
                identifier=f"raw-{os.path.basename(dev)}-{i}",
                device=dev,
            )
            endpoints.append(ep)
        return endpoints

    def teardown(self) -> None:
        """No teardown required for raw block devices."""


class KvmBlockClientEndpoints(BlockClientEndpoints):
    """Formatted and mounted VM block device endpoints (replaces kvmrbdfio provisioning)."""

    def mount(self) -> Sequence[Endpoint]:
        endpoints: list[Endpoint] = []
        clients = settings.getnodes("clients")
        for i, dev in enumerate(self.block_devices):
            bnm = os.path.basename(dev)
            mtpt = f"/srv/cbt-kvm-{bnm}"
            self._remote.run_command(clients, CommandSpec(["sudo", "mkfs.ext4", "-F", dev], check=True))
            self._remote.run_command(clients, CommandSpec(["sudo", "mkdir", "-p", mtpt], check=True))
            self._remote.run_command(
                clients, CommandSpec(["sudo", "mount", "-t", "ext4", "-o", "noatime", dev, mtpt], check=True)
            )
            ep = Endpoint(
                kind=EndpointKind.DIRECTORY,
                identifier=f"kvm-{bnm}-{i}",
                path=mtpt,
                device=dev,
            )
            endpoints.append(ep)
        return endpoints

    def teardown(self) -> None:
        """Unmount, then remove the empty mount directory. Never ``rm -rf``, never wipe the device (master plan P1)."""
        clients = settings.getnodes("clients")
        for dev in self.block_devices:
            bnm = os.path.basename(dev)
            mtpt = f"/srv/cbt-kvm-{bnm}"
            # Two separate commands, each check=True, so a failed umount raises before rmdir runs and leaves the
            # mount and its data untouched. List form: no shell, no manual quoting.
            self._remote.run_command(clients, CommandSpec(["sudo", "umount", mtpt], check=True))
            self._remote.run_command(clients, CommandSpec(["sudo", "rmdir", mtpt], check=True))
```

---

#### 4.2.4 Factory Redesign ([`client_endpoints/factory.py`](../../client_endpoints/factory.py))

```python
"""Factory for instantiating typed ClientEndpoints without global singleton caching."""

from typing import Any, Optional

from client_endpoints.block_client_endpoints import (
    KvmBlockClientEndpoints,
    RawBlockClientEndpoints,
)
from client_endpoints.cephfsfuse_client_endpoints import CephfsFuseClientEndpoints
from client_endpoints.cephfskernel_client_endpoints import CephfsKernelClientEndpoints
from client_endpoints.client_endpoints import ClientEndpoints
from client_endpoints.librbd_client_endpoints import LibrbdClientEndpoints
from client_endpoints.rbdfuse_client_endpoints import RbdFuseClientEndpoints
from client_endpoints.rbdkernel_client_endpoints import RbdKernelClientEndpoints
from client_endpoints.rbdnbd_client_endpoints import RbdNbdClientEndpoints
from client_endpoints.rbdtcmu_client_endpoints import RbdTcmuClientEndpoints
from client_endpoints.rgws3_client_endpoints import RgwS3ClientEndpoints
from remote import RemoteExecutor
import settings

DRIVER_MAP: dict[str, type[ClientEndpoints]] = {
    "librbd": LibrbdClientEndpoints,
    "rbd-kernel": RbdKernelClientEndpoints,
    "rbd-nbd": RbdNbdClientEndpoints,
    "rbd-fuse": RbdFuseClientEndpoints,
    "rbd-tcmu": RbdTcmuClientEndpoints,
    "cephfs-kernel": CephfsKernelClientEndpoints,
    "cephfs-fuse": CephfsFuseClientEndpoints,
    "s3": RgwS3ClientEndpoints,
    "raw-block": RawBlockClientEndpoints,
    "kvm-block": KvmBlockClientEndpoints,
    "mounted-block": KvmBlockClientEndpoints,
}


def create_client_endpoints(
    config: dict[str, Any],
    cluster: Optional[Any] = None,
    remote: Optional[RemoteExecutor] = None,
) -> ClientEndpoints:
    """Instantiate a ClientEndpoints driver from configuration dict."""
    driver = str(config.get("driver", "librbd")).lower()
    cls = DRIVER_MAP.get(driver)
    if cls is None:
        raise ValueError(f"Unknown client_endpoints driver: {driver!r}. Supported: {list(DRIVER_MAP.keys())}")
    return cls(config=config, cluster=cluster, remote=remote)


def get_client_endpoints_by_name(
    name: str,
    cluster: Optional[Any] = None,
    remote: Optional[RemoteExecutor] = None,
) -> ClientEndpoints:
    """Retrieve configuration from settings.client_endpoints and instantiate driver."""
    ce_config = settings.client_endpoints.get(name)
    if ce_config is None:
        raise ValueError(f"No client_endpoints with name {name!r} found in settings.")
    config_dict = dict(ce_config)
    config_dict.setdefault("name", name)
    return create_client_endpoints(config_dict, cluster=cluster, remote=remote)
```

---

## 5. Migration Plan & Step-by-Step Acceptance Criteria

```mermaid
graph TD
    PreReq[RemoteExecutorPlan RE1a-c: typed RemoteExecutor interface and ssh backend available] --> Step1[Step 1: Core Types & ClientEndpoints ABC]
    Step1 --> Step2[Step 2: Ceph Base & Librbd / S3 Migration]
    Step2 --> Step3[Step 3: Block Device Drivers (KVM & Raw)]
    Step3 --> Step4[Step 4: Factory Refactoring & Cache Removal]
    Step4 --> UnblockFio[UNBLOCKS: FioConsolidationPlan]
    Step4 --> Step5[Step 5: CephFS & Kernel/NBD/FUSE/TCMU Drivers]
    Step5 --> Step6[Step 6: Consumer Migration (FIO & Hsbench)]
    Step6 --> Step7[Step 7: Mypy Override Removal & Strict Typing Gate]
```

### 5.1 Minimal Steps to Unblock `FioConsolidationPlan`

> **Critical Handshake:**
> `FioConsolidationPlan` is unblocked **immediately after Step 4 is complete**.
>
> **What FIO Consolidation Can Assume Exists After Step 4:**
> 1. `from client_endpoints.endpoint_types import Endpoint, EndpointKind` is fully typed and available.
> 2. `from client_endpoints.factory import create_client_endpoints, get_client_endpoints_by_name` is available and returns fresh, un-cached instances.
> 3. `ClientEndpoints.initialize()` and `ClientEndpoints.get_endpoints_for_count(count)` work for `librbd`, `s3`, `raw-block`, and `kvm-block`.
> 4. `ClientEndpoints.teardown()` is callable on all instances.

---

### 5.2 Detailed Implementation Steps

#### Step 1: Core Types and Base `ClientEndpoints` ABC
- **Scope:**
  - Create [`client_endpoints/endpoint_types.py`](../../client_endpoints/endpoint_types.py) with `EndpointKind` enum and `Endpoint` frozen dataclass.
  - Rewrite [`client_endpoints/client_endpoints.py`](../../client_endpoints/client_endpoints.py) as a typed abstract base class with injected `RemoteExecutor`, `provision()`, `mount()`, `teardown()`, and `get_endpoints_for_count()`.
- **Acceptance Criteria:**
  - Strict mypy passes on `client_endpoints/endpoint_types.py` and `client_endpoints/client_endpoints.py`.
  - Unit tests in `tests/test_client_endpoints_base.py` verify dataclass immutability, `shell_token` generation, and lifecycle method contracts.

#### Step 2: Migrate `CephClientEndpoints`, `LibrbdClientEndpoints`, and `RgwS3ClientEndpoints`
- **Scope:**
  - Refactor [`client_endpoints/ceph_client_endpoints.py`](../../client_endpoints/ceph_client_endpoints.py): replace all `common.pdsh` calls with `self._remote.run_command(nodes, CommandSpec(...))` and implement typed RBD pool/image creation.
  - Refactor [`client_endpoints/librbd_client_endpoints.py`](../../client_endpoints/librbd_client_endpoints.py) to return `EndpointKind.RBD` instances with `pool` and `image` populated. Implement `teardown()` to delete only the pools and images this run created (ownership recorded by `provision()`), never when `use_existing_volumes` is set.
  - Refactor [`client_endpoints/rgws3_client_endpoints.py`](../../client_endpoints/rgws3_client_endpoints.py) to return `EndpointKind.S3` instances with `url`, `access_key`, and `secret_key`.
- **Acceptance Criteria:**
  - `LibrbdClientEndpoints.mount()` returns a sequence of `Endpoint(kind=EndpointKind.RBD, pool="...", image="...")`.
  - `RgwS3ClientEndpoints.mount()` returns `Endpoint(kind=EndpointKind.S3, url="...", access_key="...", secret_key="...")`.
  - Zero imports of `common.pdsh` in these files.
  - Unit tests in `tests/test_client_endpoints_librbd.py` and `tests/test_client_endpoints_s3.py` verify remote commands and return structures with mocked `RemoteExecutor`.

#### Step 3: Implement Block Device Drivers (`KvmBlock` and `RawBlock`)
- **Scope:**
  - Create [`client_endpoints/block_client_endpoints.py`](../../client_endpoints/block_client_endpoints.py) implementing `RawBlockClientEndpoints` (`EndpointKind.BLOCK_DEVICE`) and `KvmBlockClientEndpoints` (`EndpointKind.DIRECTORY`).
  - Implement full `mount()` (mkfs, mount) and `teardown()` (umount, dir removal) for `KvmBlock`.
- **Acceptance Criteria:**
  - `RawBlockClientEndpoints.mount()` returns `Endpoint(kind=EndpointKind.BLOCK_DEVICE, device="/dev/vdb")`.
  - `KvmBlockClientEndpoints.mount()` executes `mkfs.ext4` and `mount` via `self._remote.run_command(..., CommandSpec([...], check=True))` and returns `Endpoint(kind=EndpointKind.DIRECTORY, path="/srv/cbt-kvm-vdb")`.
  - Unit tests in `tests/test_client_endpoints_block.py` assert exact remote shell commands for mount and teardown.

#### Step 4: Factory Redesign & Singleton Cache Removal
- **Scope:**
  - Create [`client_endpoints/factory.py`](../../client_endpoints/factory.py) with `create_client_endpoints` and `get_client_endpoints_by_name`.
  - Update top-level [`client_endpoints_factory.py`](../../client_endpoints_factory.py) to delegate to `client_endpoints.factory` for backwards compatibility.
  - Delete `ce_objects` global cache.
- **Acceptance Criteria:**
  - Factory returns fresh, independently-owned `ClientEndpoints` instances for every call.
  - Unit tests in `tests/test_client_endpoints_factory.py` pass without cross-test state leakage.

#### Step 4b (CE4b): `EndpointRegistry` and end-of-run teardown (master plan R3, R10, P15, OQ-3, OQ-4)
- **Scope:**
  - Create `client_endpoints/registry.py` with `EndpointRegistry`: owns `ClientEndpoints` objects for one run, keyed by the endpoints name (or a key derived from the legacy inline config); provisions the maximum required count once; invalidates entries when the cluster is re-initialised.
  - Ownership tracking: `provision()` records each pool, image, mount and mapping it **created** in this run. Anything that already existed is never recorded.
  - `finalize(success: bool)`: if `success`, call `teardown()` on every registered object (skipped when `teardown: false`); if not, call nothing and log one WARNING listing every object left behind with the commands to remove it by hand. A failure inside `teardown()` is logged and does not change the return code.
  - `cbt.py`: create the registry, move the initialise/prefill loop inside the `try`, keep a success flag, call `finalize(success)` from a `finally`, and count `KeyboardInterrupt` as a failure (the existing bare `except` already catches it).
- **Acceptance Criteria (`tests/test_client_endpoints_registry.py`, remote boundary mocked):**
  - Successful run: the pool and images created by `provision()` are removed once, after the last iteration, not between iterations.
  - Failed run (exception in `run()`): zero removal commands are issued, and the WARNING names each leftover object.
  - Failure during the initialise or prefill phase (before any run) also leaves everything in place.
  - `use_existing_volumes: true`: zero `rbd create`, `mkpool`, `rmpool`, `rbd rm`, `umount` or `rmdir` commands are issued at any point.
  - A pool or image that existed before the run is never removed, even without `use_existing_volumes`.
  - `teardown: false` leaves everything in place after a successful run.
  - A `teardown()` that raises does not stop the remaining objects being torn down, and does not change the return code.
  - Cluster re-initialisation (`rebuild_every_test`) invalidates entries, so nothing stale is torn down.
  - `provision()` called twice, and again with a larger count, issues no `rmpool` and creates only the new images.

#### Step 5: Migrate Remaining Ceph Drivers (`RbdKernel`, `RbdNbd`, `RbdFuse`, `RbdTcmu`, `CephfsKernel`, `CephfsFuse`)
- **Scope:**
  - Fix `RbdFuseClientEndpoints` constructor typo (`def _init__` $\rightarrow$ `def __init__`).
  - Migrate all mapped RBD and CephFS drivers to use `self._remote.run_command`.
  - Implement explicit `teardown()` for each: `rbd unmap`, `rbd-nbd unmap`, `targetcli` cleanup, `ceph-fuse` kill, and `umount`.
- **Acceptance Criteria:**
  - All 8 Ceph drivers pass unit tests asserting remote commands for create, mount, and teardown.
  - Grep across `client_endpoints/` yields zero occurrences of `common.pdsh`.

#### Step 6: Update Consumers (`Fio` and `Hsbench`)
- **Scope:**
  - Update [`benchmark/fio.py`](../../benchmark/fio.py) and [`benchmark/hsbench.py`](../../benchmark/hsbench.py) to consume typed `Endpoint` objects instead of raw strings and dicts.
  - In `fio.py`: fix the KB/MB error message in `create_endpoints()` and map `EndpointKind` cleanly.
  - Provide backwards-compatible inline endpoint construction for benchmarks lacking a `client_endpoints:` YAML block.
- **Acceptance Criteria:**
  - `test_bm_fio.py` and `test_bm_hsbench.py` pass with full object instantiation and mocked remote boundaries.
  - Size check error messages format sizes in MB.

#### Step 7: Move Package to Strict Mypy Gate
- **Scope:**
  - Remove `client_endpoints_factory` from `pyproject.toml` `ignore_errors = true`.
  - Ensure zero entries for `client_endpoints.*` in `pyproject.toml`.
- **Acceptance Criteria:**
  - `mypy --config-file pyproject.toml client_endpoints/` runs in strict mode and reports zero errors.
  - `ruff` and `black` pass on all files in `client_endpoints/`.

---

## 6. Risks, Backwards Compatibility & YAML Mapping

### 6.1 Backwards Compatibility for User YAML

1. **Explicit `client_endpoints:` Section (Standard Workflow):**
   Existing configuration files like [`example/example-client_endpoints.yaml`](../../example/example-client_endpoints.yaml) continue to work without any modification:
   ```yaml
   client_endpoints:
     fiotest:
       driver: 'librbd'
       endpoints_per_client: 2
       endpoint_size: 65536
       pool_profile: replication

   benchmarks:
     fio:
       client_endpoints: 'fiotest'
   ```

2. **Inline Legacy Benchmark YAML (Implicit Translation):**
   Legacy configs defining benchmarks without an external `client_endpoints:` section are automatically translated internally into an implicit `ClientEndpoints` instance:
   ```yaml
   # Legacy YAML (continues working unchanged):
   benchmarks:
     librbdfio:
       volumes_per_client: 4
       vol_size: 65536
       poolname: 'cbt-librbdfio'
       use_existing_volumes: false
   ```
   *Internal Translation:*
   The consolidated Fio benchmark factory constructs:
   `create_client_endpoints({"driver": "librbd", "endpoints_per_client": 4, "endpoint_size": 65536, "pool_name": "cbt-librbdfio", "use_existing_volumes": False}, cluster=cluster)`.

3. **Block Device Benchmarks (`rawfio` / `kvmrbdfio`):**
   ```yaml
   # Legacy YAML (continues working unchanged):
   benchmarks:
     rawfio:
       block_devices: '/dev/vdb, /dev/vdc'
   ```
   *Internal Translation:*
   Maps to `create_client_endpoints({"driver": "raw-block", "block_devices": "/dev/vdb, /dev/vdc"})`.

---

### 6.2 Key Risks & Mitigations

1. **RBD/NBD/TCMU Unmap Failures During Teardown:**
   - *Risk:* If a benchmark is aborted mid-run or FIO crashes, mapped block devices might be busy (`EBUSY`), causing `rbd unmap` to fail and block subsequent runs.
   - *Mitigation:* Ensure `teardown()` terminates any active exerciser processes (`killall fio`) *before* unmounting and unmapping, and logs descriptive warnings on cleanup failures without crashing CBT's result-collection phase.
2. **Workload Sweep Target Mismatch:**
   - *Risk:* A workload sweeps `volumes_per_client: [1, 2, 4]` followed by `volumes_per_client: [8]`. If only 4 images were provisioned, the 8-volume workload fails.
   - *Mitigation:* The benchmark pre-scans all workload parameter sets during `initialize()`, finds $\max(\text{volumes\_per\_client})$, and invokes `ClientEndpoints.provision(max_count)`.

---

## 7. Contract Changes & STRUCTURE.md Updates

### 7.1 Contract Changes (Relative to `BenchmarkModernisationPlan.md` C2)

1. **`Endpoint` Dataclass Fields:** Contract C2 is made concrete with `EndpointKind` enum and typed optional fields (`path`, `pool`, `image`, `device`, `url`, `access_key`, `secret_key`), plus `.shell_token`.
2. **Dynamic Volume Slicing:** Added `ClientEndpoints.get_endpoints_for_count(count: int) -> Sequence[Endpoint]` to formally resolve the workload sweep requirement.
3. **Pluggable Drivers:** Formalised driver registry mapping (`librbd`, `rbd-kernel`, `rbd-nbd`, `rbd-fuse`, `rbd-tcmu`, `cephfs-kernel`, `cephfs-fuse`, `s3`, `raw-block`, `kvm-block`).

---

### 7.2 File Add / Move / Delete List for `STRUCTURE.md`

#### Added Files:
- [`client_endpoints/endpoint_types.py`](../../client_endpoints/endpoint_types.py) — `Endpoint` dataclass and `EndpointKind` enum.
- [`client_endpoints/block_client_endpoints.py`](../../client_endpoints/block_client_endpoints.py) — `RawBlockClientEndpoints` and `KvmBlockClientEndpoints`.
- [`client_endpoints/factory.py`](../../client_endpoints/factory.py) — Modernised typed factory without global caching.
- [`tests/test_client_endpoints_base.py`](../../tests/test_client_endpoints_base.py) — Base class & endpoint dataclass unit tests.
- [`tests/test_client_endpoints_block.py`](../../tests/test_client_endpoints_block.py) — Block driver unit tests.
- [`docs/plans/ClientEndpointsPlan.md`](ClientEndpointsPlan.md) — This document.

#### Modified Files:
- [`client_endpoints/__init__.py`](../../client_endpoints/__init__.py) — Export public types, base classes, and factory.
- [`client_endpoints/client_endpoints.py`](../../client_endpoints/client_endpoints.py) — Strictly typed `ClientEndpoints` ABC.
- [`client_endpoints/ceph_client_endpoints.py`](../../client_endpoints/ceph_client_endpoints.py) — Migrated to `RemoteExecutor`, typed helpers.
- [`client_endpoints/librbd_client_endpoints.py`](../../client_endpoints/librbd_client_endpoints.py) — Produces `EndpointKind.RBD`, teardown support.
- [`client_endpoints/rbdkernel_client_endpoints.py`](../../client_endpoints/rbdkernel_client_endpoints.py) — Migrated to `RemoteExecutor`, teardown support.
- [`client_endpoints/rbdnbd_client_endpoints.py`](../../client_endpoints/rbdnbd_client_endpoints.py) — Migrated to `RemoteExecutor`, teardown support.
- [`client_endpoints/rbdfuse_client_endpoints.py`](../../client_endpoints/rbdfuse_client_endpoints.py) — Fixed constructor bug, migrated to `RemoteExecutor`.
- [`client_endpoints/rbdtcmu_client_endpoints.py`](../../client_endpoints/rbdtcmu_client_endpoints.py) — Migrated to `RemoteExecutor`, teardown support.
- [`client_endpoints/cephfskernel_client_endpoints.py`](../../client_endpoints/cephfskernel_client_endpoints.py) — Migrated to `RemoteExecutor`, teardown support.
- [`client_endpoints/cephfsfuse_client_endpoints.py`](../../client_endpoints/cephfsfuse_client_endpoints.py) — Migrated to `RemoteExecutor`, teardown support.
- [`client_endpoints/rgws3_client_endpoints.py`](../../client_endpoints/rgws3_client_endpoints.py) — Produces `EndpointKind.S3`, typed credentials.
- [`client_endpoints_factory.py`](../../client_endpoints_factory.py) — Deprecation shim delegating to `client_endpoints.factory`.
- [`pyproject.toml`](../../pyproject.toml) — Removed `client_endpoints_factory` from mypy override strata.
- [`STRUCTURE.md`](../../STRUCTURE.md) — Updated `client_endpoints/` file descriptions.

#### Deleted Files:
- None (top-level `client_endpoints_factory.py` preserved as a compatibility shim).

---

## 8. Open Questions

### Question 1: Ownership of Prefill Execution
- **Issue:** Should `ClientEndpoints` execute the prefill step (writing initial data to targets), or should prefill execution remain in the Benchmark command layer?
- **Options:**
  - **(A) Benchmark command layer owns prefill execution (Recommended):** The endpoint layer provides target descriptors (`Endpoint`), while the FIO command layer (Contract C3) constructs and fans out the `--rw=write --bs=4M` FIO command via `RemoteExecutor`. This adheres strictly to Contract C3 ("single place where the FIO command is constructed") and keeps `ClientEndpoints` free of FIO CLI dependencies.
  - **(B) `ClientEndpoints` owns prefill execution:** Endpoints run prefill directly inside `mount()`. This couples `ClientEndpoints` directly to FIO binaries and options.
- **Recommendation:** Option (A).

---

### Question 2: Per-Host Explicit Naming vs Shell Backticks
- **Issue:** `LibrbdClientEndpoints` and `Fio` currently format endpoint strings with shell backticks (`` `hostname -f` ``) so a single broadcast command resolves different image names per node. When commands are executed without a subshell, backticks are not evaluated.
- **Options:**
  - **(A) Hybrid naming with `.shell_token` and explicit host resolution (Recommended):** `Endpoint` dataclass stores explicit per-host names (`client01-0`, `client02-0`), while providing a `.shell_token` property for single-string broadcast where remote shell expansion is active.
  - **(B) Pure explicit per-host command generation:** The benchmark builds a dedicated command string per client node and dispatches them individually.
- **Recommendation:** Option (A).

---

### Question 3: Dynamic Target Expansion vs Upfront Max Provisioning
- **Issue:** When a Workload sweeps `volumes_per_client` (e.g. `[1, 2, 4, 8]`), when should the 8 images be provisioned?
- **Options:**
  - **(A) Upfront provisioning of $\max(\text{volumes\_per\_client})$ (Recommended):** Benchmark inspects all parameter sets before the first run cell and provisions the maximum number of targets once. Slices of `self.endpoints[:count]` are used for smaller runs.
  - **(B) Dynamic re-provisioning on each cell:** Destroy and re-create pools/images whenever target count changes.
- **Recommendation:** Option (A) for performance and reduced pool churn, with Option (B) fallback only if target sizes or pool profiles change between workloads.

---

### Question 4: Deprecation Timeline for Top-Level `client_endpoints_factory.py`
- **Issue:** `client_endpoints_factory.py` currently lives at the top-level repo root, violating modular packaging conventions.
- **Options:**
  - **(A) Move to `client_endpoints/factory.py` and leave a thin deprecation alias at root (Recommended):** Preserves compatibility for any external scripts while moving active imports to `from client_endpoints.factory import ...`.
  - **(B) Delete top-level file immediately in Phase 1:** Cleaner, but breaks any out-of-tree consumer.
- **Recommendation:** Option (A).
