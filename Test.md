# Operator management system — design document

**Project:** 4GD.AI Automation Platform  
**Status:** Draft  
**Scope:** Operator lifecycle management on a single EC2 instance using Prefect as the orchestration and state layer

---

## 1. Overview

An **Operator** is the abstraction for a single automation worker — one Prefect worker process, one RDP session to a target Windows machine, and two application windows that must be running before automation workflows can be dispatched to it.

The system manages the full Operator lifecycle from the UI: EC2 startup, RDP connection, application launch, worker health monitoring, graceful shutdown, and decommissioning.

### Design principles

- **No separate database.** State lives in Prefect (worker health, flow run status) and AWS (EC2 instance state). Static config is stored as Prefect variables. Nothing is cached in a bespoke store.
- **Convention over configuration.** The operator name is the single key — worker pool, Vault path, Prefect variable key, and deployment tags are all derived automatically.
- **Prefect-native lifecycle.** The entire setup sequence (EC2 start → RDP → app launch → worker start) is a Prefect deployment (`operator/start`) executed by a dedicated manager worker. The Operator's status is a function of that flow run's state.
- **Minimal registration.** Creating an Operator requires exactly 6 inputs: name, EC2 instance ID, RDP host, and two app launch configs. Everything else is derived.

---

## 2. What is an Operator

An Operator maps to a specific `(worker_name, EC2_instance, RDP_target_host)` tuple. Multiple Operators can share one EC2 instance but each gets its own:

- Prefect worker process (one per worker pool)
- RDP session (one per target host)
- Application windows (two, launched in sequence)

### Naming convention

```
op-{env}-{nn}
```

Examples: `op-prod-01`, `op-prod-02`, `op-dev-01`, `op-stg-01`

`env` is lowercase (`prod`, `dev`, `stg`). `nn` is zero-padded two-digit index.

### Derived values

Given operator name `op-prod-01`, all of the following are derived automatically — nothing is entered by the user or stored separately:

| Property | Derived value |
|---|---|
| Worker pool | `op-prod-01` |
| Prefect variable key | `operator.op-prod-01` |
| Vault credential path | `secret/operators/op-prod-01` |
| Deployment tag | `operator:op-prod-01` |

### Convention derivation

```mermaid
flowchart LR
    N["operator name\nop-prod-01"]
    N --> P["worker pool\nop-prod-01"]
    N --> V["Prefect variable key\noperator.op-prod-01"]
    N --> K["Vault path\nsecret/operators/op-prod-01"]
    N --> T["deployment tag\noperator:op-prod-01"]
```

---

## 3. Stored configuration

### 3.1 Prefect variable (one per Operator)

Key: `operator.{name}`

```json
{
  "ec2_instance_id": "i-0ab3c2d9",
  "rdp_host": "10.0.1.45",
  "apps": [
    { "name": "SAP GUI",  "launch_cmd": "C:\\SAP\\sapgui.exe" },
    { "name": "Chrome",   "launch_cmd": "C:\\Chrome\\chrome.exe" }
  ]
}
```

`ec2_instance_id` and `rdp_host` are the only non-derivable values. `apps` is fixed at two entries — ordered, sequential.

### 3.2 Global Prefect variables (shared defaults)

| Key | Description | Default |
|---|---|---|
| `operator.heartbeat_interval_seconds` | How often the health-check flow polls | `30` |
| `operator.heartbeat_timeout_seconds` | Missed heartbeat threshold before Degraded | `120` |
| `operator.drain_grace_period_seconds` | Time allowed for Wrapping up before force stop | `300` |
| `operator.app_launch_timeout_seconds` | Timeout per app before Setup failed | `60` |

### 3.3 Vault (per Operator)

Path: `secret/operators/{name}`

```json
{
  "rdp_username": "...",
  "rdp_password": "..."
}
```

Credentials are never entered in the UI or stored in Prefect variables.

### 3.4 What is NOT stored

The following are queried live at runtime and never cached:

| Data | Live source |
|---|---|
| EC2 instance state | `ec2:DescribeInstances` |
| Worker online / heartbeat | `GET /api/work-pools/{pool}/workers` |
| Setup flow run status | `GET /api/flow-runs/{id}` |

### 3.5 Configuration ownership map

```mermaid
flowchart TD
    subgraph Input["User enters — 6 fields only"]
        A["operator name"]
        B["ec2_instance_id"]
        C["rdp_host"]
        D["app 1: name + launch_cmd"]
        E["app 2: name + launch_cmd"]
    end

    subgraph PV["Prefect variable · operator.{name}"]
        B2["ec2_instance_id"]
        C2["rdp_host"]
        D2["apps array"]
    end

    subgraph Derived["Derived — never stored"]
        F["worker pool"]
        G["variable key"]
        H["vault path"]
        I["deployment tag"]
    end

    subgraph Vault["Vault · secret/operators/{name}"]
        J["rdp_username"]
        K["rdp_password"]
    end

    subgraph Live["Queried live — never cached"]
        L["EC2 state"]
        M["worker heartbeat"]
        N["flow run status"]
    end

    A -->|"drives"| Derived
    B --> B2
    C --> C2
    D --> D2
    E --> D2
```

---

## 4. Operator lifecycle states

### 4.1 Full state machine

```mermaid
stateDiagram-v2
    [*] --> Registered : register

    Registered --> Connecting : initiate start

    Connecting --> LaunchingApps : RDP session open
    Connecting --> SetupFailed : timeout / RDP refused

    LaunchingApps --> Ready : both apps confirmed running
    LaunchingApps --> SetupFailed : app launch timeout

    Ready --> WrappingUp : wind down (manual)
    Ready --> Degraded : heartbeat missed > threshold

    WrappingUp --> Offline : active runs complete
    WrappingUp --> Offline : force stop

    Degraded --> Connecting : recover (manual)
    Degraded --> Offline : force stop

    SetupFailed --> Connecting : retry

    Offline --> Connecting : restart

    note right of Connecting
        EC2 starting
        Vault creds fetched
        RDP connecting
    end note

    note right of LaunchingApps
        App 1 launch → confirm
        App 2 launch → confirm
        Sequential, ordered
    end note

    note right of Ready
        Worker heartbeat active
        Accepting workflow runs
        RDP session open
    end note
```

### 4.2 State definitions

| State | Meaning | RDP session | Worker process |
|---|---|---|---|
| Registered | Config exists, never started | None | None |
| Connecting | EC2 starting, RDP opening | Opening | None |
| Launching apps | Apps being started in sequence | Open | None |
| Ready | Fully operational | Open | Running |
| Wrapping up | Finishing active runs | Open | Running (draining) |
| Offline | Stopped cleanly | Closed | Stopped |
| Degraded | Missed heartbeat threshold | Open (assumed) | Unknown |
| Setup failed | Error during Connecting or Launching | Closed | None |

### 4.3 Happy path

```mermaid
flowchart LR
    R([Registered])
    C([Connecting])
    L([Launching apps])
    RD([Ready])
    W([Wrapping up])
    O([Offline])

    R -->|"initiate"| C
    C -->|"RDP open"| L
    L -->|"apps confirmed"| RD
    RD -->|"wind down"| W
    W -->|"runs done"| O
    O -.->|"restart"| C

    style RD fill:#E1F5EE,stroke:#0F6E56,color:#085041
    style O fill:#F1EFE8,stroke:#5F5E5A,color:#444441
    style C fill:#FAEEDA,stroke:#854F0B,color:#633806
    style L fill:#EEEDFE,stroke:#534AB7,color:#3C3489
    style W fill:#FAECE7,stroke:#993C1D,color:#712B13
    style R fill:#F1EFE8,stroke:#5F5E5A,color:#444441
```

### 4.4 Error and recovery paths

```mermaid
flowchart LR
    C([Connecting])
    L([Launching apps])
    RD([Ready])
    SF([Setup failed])
    DG([Degraded])
    O([Offline])

    C -->|"timeout / refused"| SF
    L -->|"app timeout"| SF
    SF -->|"retry"| C

    RD -->|"heartbeat lost"| DG
    DG -->|"recover"| C
    DG -->|"force stop"| O

    style SF fill:#FCEBEB,stroke:#A32D2D,color:#791F1F
    style DG fill:#FCEBEB,stroke:#A32D2D,color:#791F1F
    style RD fill:#E1F5EE,stroke:#0F6E56,color:#085041
    style O fill:#F1EFE8,stroke:#5F5E5A,color:#444441
    style C fill:#FAEEDA,stroke:#854F0B,color:#633806
    style L fill:#EEEDFE,stroke:#534AB7,color:#3C3489
```

---

## 5. Architecture

### 5.1 Component overview

```mermaid
flowchart TB
    subgraph UI["UI / API layer"]
        Web["Operator UI"]
    end

    subgraph Prefect["Prefect (cloud or self-hosted)"]
        D1["operator/start\ndeployment"]
        D2["operator/stop\ndeployment"]
        D3["operator/health-check\ndeployment · scheduled"]
        PV["Prefect variables\noperator.{name}"]
    end

    subgraph Manager["Manager worker · always-on · t3.micro"]
        MW["Prefect worker\nexecutes operator/* flows"]
    end

    subgraph EC2["Target EC2 · Windows · single instance v1"]
        W1["op-prod-01\nworker + RDP → 10.0.1.45"]
        W2["op-prod-02\nworker + RDP → 10.0.1.46"]
        W3["op-dev-01\nworker + RDP → 10.0.1.48"]
    end

    subgraph Ext["External systems"]
        AWS["AWS EC2 API"]
        Vault["Vault"]
    end

    Web -->|"trigger flow run"| Prefect
    Web -->|"read worker state"| Prefect
    Web -->|"describe instance"| AWS
    MW -->|"polls + executes"| Prefect
    MW -->|"start / stop / describe"| AWS
    MW -->|"fetch RDP creds"| Vault
    MW -.->|"RDP + app launch"| EC2
```

### 5.2 State source of truth

```mermaid
flowchart LR
    UI["Operator UI"]

    subgraph Sources["Live state — no DB"]
        P["Prefect API\nworker heartbeat · flow run status"]
        A["AWS EC2 API\ninstance running state"]
        PV["Prefect variables\nec2_id · rdp_host · apps"]
    end

    UI -->|"GET /work-pools/{pool}/workers"| P
    UI -->|"GET /flow-runs?deployment=operator/start"| P
    UI -->|"ec2:DescribeInstances"| A
    UI -->|"Variable.get(operator.{name})"| PV
```

| What the UI shows | Source | Call |
|---|---|---|
| EC2 running? | AWS | `ec2:DescribeInstances` |
| Setup in progress? | Prefect | `GET /api/flow-runs?deployment=operator/start` |
| Worker online? | Prefect | `GET /api/work-pools/{pool}/workers` |
| Last heartbeat | Prefect | Worker `last_heartbeat_time` field |
| Config | Prefect variable | `Variable.get("operator.{name}")` |

---

## 6. Prefect deployments

### 6.1 `operator/start`

**Trigger:** UI "Start operator" button. Single input: `operator_name`.

```mermaid
flowchart TD
    A([operator/start triggered]) --> B["Load Variable.get\noperator.{name}"]
    B --> C["Derive vault_path\nsecret/operators/{name}"]
    C --> D["ec2:StartInstances\npoll DescribeInstances until running"]
    D -->|"EC2 timeout"| ERR1(["Setup failed\nEC2 did not start"])
    D -->|"running"| E["vault_get vault_path\nfetch rdp_username + rdp_password"]
    E --> F["Open RDP session\nrdp_host:3389"]
    F -->|"refused / timeout"| ERR2(["Setup failed\nRDP unreachable"])
    F -->|"open"| G["Launch app 1\nSSM Run Command: launch_cmd"]
    G --> G2["Poll app 1 readiness\nprocess / window title check"]
    G2 -->|"timeout"| ERR3(["Setup failed\napp 1 did not start"])
    G2 -->|"confirmed"| H["Launch app 2\nSSM Run Command: launch_cmd"]
    H --> H2["Poll app 2 readiness"]
    H2 -->|"timeout"| ERR4(["Setup failed\napp 2 did not start"])
    H2 -->|"confirmed"| I["prefect worker start\n--pool {operator_name}"]
    I --> J["Poll Prefect API\nwait for worker heartbeat"]
    J -->|"heartbeat seen"| K(["Operator → Ready"])

    style K fill:#E1F5EE,stroke:#0F6E56,color:#085041
    style ERR1 fill:#FCEBEB,stroke:#A32D2D,color:#791F1F
    style ERR2 fill:#FCEBEB,stroke:#A32D2D,color:#791F1F
    style ERR3 fill:#FCEBEB,stroke:#A32D2D,color:#791F1F
    style ERR4 fill:#FCEBEB,stroke:#A32D2D,color:#791F1F
```

### 6.2 `operator/stop`

**Trigger:** UI "Wrap up" button. Input: `operator_name`.

```mermaid
flowchart TD
    A([operator/stop triggered]) --> B["Pause Prefect worker\nno new runs accepted"]
    B --> C{"Active runs\non this pool?"}
    C -->|"yes"| D["Wait for runs to finish\nup to drain_grace_period_seconds"]
    D --> E{"Grace period\nexpired?"}
    E -->|"no — all done"| F
    E -->|"yes — timeout"| F
    C -->|"no"| F
    F["Stop Prefect worker process"] --> G["Close RDP session"]
    G --> H{"Stop EC2?\nconfig flag"}
    H -->|"leave running\nother operators active"| I(["Operator → Offline"])
    H -->|"stop EC2"| J["ec2:StopInstances"]
    J --> I

    style I fill:#F1EFE8,stroke:#5F5E5A,color:#444441
```

**Force stop:** skips the active runs wait — goes directly to "Stop Prefect worker process."

### 6.3 `operator/health-check`

**Schedule:** Every `heartbeat_interval_seconds` (default 30s). Runs across all registered Operators.

```mermaid
flowchart TD
    A([Scheduled trigger]) --> B["List Prefect variables\nprefix: operator."]
    B --> C["For each operator name"]
    C --> D["GET /work-pools/{name}/workers\nread last_heartbeat_time"]
    D --> E{"now − last_heartbeat\n> timeout threshold?"}
    E -->|"no"| F["Operator stays Ready\nno action"]
    E -->|"yes"| G["Emit degraded event\nlog to Prefect"]
    G --> H["Operator → Degraded\nUI reflects on next poll"]
    F --> C
    H --> C
```

---

## 7. Decommissioning

Decommissioning is **irreversible**. The Operator must be `Offline` before the sequence begins.

### 7.1 Pre-conditions

```mermaid
flowchart LR
    S{"Operator state?"}
    S -->|"Offline"| OK["Proceed to decommission"]
    S -->|"Ready or Wrapping up"| STOP["Run operator/stop\nwait for Offline"]
    S -->|"Degraded or Setup failed"| FORCE["Force stop\nthen proceed"]
    STOP --> OK
    FORCE --> OK

    style OK fill:#E1F5EE,stroke:#0F6E56,color:#085041
```

### 7.2 Decommission sequence

```mermaid
flowchart TD
    A(["Operator is Offline"]) --> B["1 · Confirm zero active runs\nGET /work-pools/{name}/runs?state=RUNNING"]
    B --> C["2 · Delete Prefect variable\nDELETE /variables/operator.{name}"]
    C --> D["3 · Delete Prefect work pool\nDELETE /work-pools/{name}"]
    D --> E["4 · Revoke Vault secret\nvault kv delete secret/operators/{name}"]
    E --> F["5 · Remove EC2 tag\nec2:DeleteTags — operator:{name}"]
    F --> G(["Operator removed from UI"])

    style A fill:#F1EFE8,stroke:#5F5E5A,color:#444441
    style G fill:#F1EFE8,stroke:#5F5E5A,color:#444441
```

### 7.3 What is NOT cleaned up automatically

| Item | Reason | Action |
|---|---|---|
| RDP credentials on target Windows machine | Outside system boundary | Manual — IT team |
| Windows user accounts / profiles on target | Outside system boundary | Manual — IT team |
| Prefect flow run history | Retained for audit | Do not delete |

### 7.4 UI guard rails

- Decommission button disabled unless Operator is `Offline`
- Confirmation modal lists all 5 cleanup steps with explicit per-step acknowledgement
- Final confirmation requires typing the operator name to proceed

---

## 8. UI structure

### 8.1 Page map

```mermaid
flowchart LR
    OL["Operators list\n/operators"]
    RO["Register operator\n/operators/register"]
    OD["Detail panel\nright side of list"]
    DC["Decommission modal"]

    OL -->|"+ Register operator"| RO
    OL -->|"click card"| OD
    OD -->|"Decommission"| DC
    RO -->|"cancel / submit"| OL
    DC -->|"confirm"| OL
```

### 8.2 Operators list — information hierarchy

```mermaid
flowchart TD
    Page["Operators list page"]
    Page --> Stats["Stats row\nTotal · Ready · Setting up · Attention"]
    Page --> Filters["Filter bar\nAll · Ready · Offline · Needs attention"]
    Page --> Cards["Operator cards (left)"]
    Page --> Detail["Detail panel (right — selected operator)"]

    Cards --> C1["name + RDP host + vault path"]
    Cards --> C2["status badge + heartbeat"]
    Cards --> C3["inline progress bar · during setup only"]

    Detail --> D1["Identity: pool · EC2 · vault path · variable key"]
    Detail --> D2["RDP session: host · status · port"]
    Detail --> D3["Apps: name + running status per app"]
    Detail --> D4["Recent events: from Prefect flow run log"]
    Detail --> D5["Actions: Start · Wrap up · Recover · Decommission"]
```

### 8.3 Register form — inputs and derivation

```mermaid
flowchart LR
    subgraph Inputs["User inputs"]
        N["operator name *"]
        I["EC2 instance ID *"]
        R["RDP host *"]
        A1["app 1 name + cmd *"]
        A2["app 2 name + cmd *"]
    end

    subgraph Preview["Live preview (read-only)"]
        PK["variable key\noperator.{name}"]
        PP["worker pool · {name}"]
        PV["vault path\nsecret/operators/{name}"]
        PT["deployment tag\noperator:{name}"]
        PJ["Prefect variable JSON"]
    end

    N --> PK & PP & PV & PT
    N & I & R & A1 & A2 --> PJ
```

---

## 9. Open questions

| # | Question | Options | Recommendation |
|---|---|---|---|
| 1 | How are app windows confirmed running? | (a) Window title polling via script, (b) Port/process check via SSM Run Command, (c) Fixed timeout | SSM Run Command — avoids RDP dependency for readiness checks |
| 2 | Should `operator/stop` also stop the EC2? | (a) Always stop EC2, (b) Leave running, (c) Configurable per Operator | Leave running by default — one EC2, multiple Operators |
| 3 | Where does the manager worker run? | (a) Always-on `t3.micro` EC2, (b) ECS Fargate on-demand | `t3.micro` (~$8/month) for v1 simplicity |
| 4 | Register → auto-start? | (a) Auto-trigger `operator/start` on register, (b) Land in Registered, start manually | Manual — Vault secret may not be provisioned at registration time |
| 5 | Multi-instance future | Current: single `ec2_instance_id` per Operator. Schema already supports multi-instance — no change needed | No action for v1 |

---

## 10. Future considerations

- **Readiness webhook:** target machine calls back on app ready rather than polling — reduces setup time and removes polling complexity from `operator/start`
- **Auto-recovery:** `operator/health-check` automatically triggers `operator/start` on `Degraded` after N consecutive missed heartbeats, without manual intervention
- **Operator groups:** tag Operators with workflow affinity so the scheduler routes specific flows to specific Operators (e.g. prod flows only to `op-prod-*`)
- **EC2 cost optimisation:** stop the EC2 during off-hours if all Operators on it are `Offline`; restart on first `operator/start` trigger of the day
- **Audit log UI:** dedicated event log view per Operator showing full lifecycle history pulled from Prefect flow run events
- **Multi-instance support:** Operators already carry `ec2_instance_id` per variable — routing to multiple EC2s requires no schema change, only manager worker logic updates
