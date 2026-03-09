# Solana Job Queue — On-Chain Message Queue

A production-grade **distributed job queue** implemented as a Solana on-chain program using Anchor. Inspired by AWS SQS and RabbitMQ, rebuilt with Solana's account model for trustless, transparent, and censorship-resistant job processing.

---

## Why Rebuild a Job Queue On-Chain?

Job queues are a fundamental backend primitive. Every production system — from e-commerce order processing to ML inference pipelines — relies on them. But traditional queues have critical weaknesses:

| Concern | Web2 Queue (SQS/RabbitMQ) | On-Chain Queue (this program) |
|---|---|---|
| **Trust** | Vendor controls the queue; can drop jobs silently | All state is on-chain; immutable audit trail |
| **Transparency** | Queue state is opaque; debugging is painful | Every enqueue/dequeue/fail is a verifiable transaction |
| **Access control** | IAM roles; single point of failure | Cryptographic keys; no central admin |
| **Censorship** | Vendor can throttle or block your queue | No entity can block a valid transaction |
| **Settlement** | Separate billing; invoice disputes | SOL fees are atomic; no hidden charges |
| **Composability** | No native smart-contract integration | Other on-chain programs can call this directly (CPI) |
| **Auditability** | CloudWatch logs (can be tampered) | Solana Explorer — public, immutable |

---

## Architecture

### Web2 Architecture (AWS SQS)

```
Producer App → AWS SQS API → SQS Service (managed) → Consumer Worker → DB
     ↑                             ↓
  HTTP REST                  Vendor's servers
                          (trust Amazon to not lose jobs)
```

**Problems:**
- Vendor dependency — if SQS goes down, your queue stops
- No verifiable history — a "delivered" message could be silently dropped
- Access control = IAM policies (complex, error-prone)
- Stale messages require manual DLQ configuration

### On-Chain Architecture (This Program)

```
Producer (signs tx) → Solana RPC → Job Queue Program (PDA) → Worker (signs tx)
                                         ↓
                              Slot-based buffer (zero_copy)
                              Every action = signed transaction
                              Full history on Solana Explorer
                              Stale job GC = permissionless
```

**How it works:**
1. **Authority** calls `initialize_queue` → creates a PDA-bound `QueueState` account with 16 empty slots
2. **Authority** calls `enqueue` → writes a `Job` into the first empty slot with priority + payload
3. **Worker** calls `dequeue` → atomically claims the highest-priority pending job (FIFO on ties)
4. **Worker** calls `complete_job` or `fail_job` → completes or retries (up to 3×, then dead-letters)
5. **Anyone** can call `requeue_stale` → permissionless GC for stuck Processing jobs (>5min timeout)
6. **Authority** can `pause`/`unpause`, `purge_dead`, or `close_queue` (recovers rent)

---

## Program Design

### Accounts

```
QueueState (zero_copy PDA, ~4KB)
├── authority: Pubkey          — Who can enqueue jobs + admin ops
├── worker: Pubkey             — Who can dequeue/complete/fail jobs
├── name: [u8; 32]             — Queue identifier
├── count: u64                 — Active jobs (pending + processing)
├── total_enqueued/completed/failed: u64
├── paused: u8                 — 0=active, 1=paused
└── jobs: [Job; 16]            — Slot-based buffer (STATUS_EMPTY = 255)

Job
├── id: u64                    — Monotonic ID (starts at 1; 0 = never assigned)
├── job_type: [u8; 32]         — e.g. "email", "resize-image"
├── payload: [u8; 128]         — Arbitrary JSON payload
├── error: [u8; 32]            — Last error message (on failure)
├── status: u8                 — 255=Empty 0=Pending 1=Processing 2=Completed 3=Dead
├── priority: u8               — 0-10 (higher = dequeued first)
├── enqueued_at / started_at / completed_at: i64
└── retries: u8                — Auto-retry up to 3×
```

### Key Design Decisions

**`zero_copy` accounts** — Solana programs have a 4KB stack limit. A buffer with 16 jobs of 128-byte payloads would overflow the stack during deserialization. `zero_copy` memory-maps the struct directly from account data, bypassing the stack entirely. This is the same technique used by Serum's orderbook.

**Slot-based buffer (not ring buffer)** — Completed/failed jobs free their slot immediately (`STATUS_EMPTY`), allowing any slot to be reused. This eliminates the classic ring buffer corruption where out-of-order completions can permanently lock slots.

**Job IDs start at 1** — ID 0 is reserved/invalid. This prevents false-positive matches on zero-initialized slots, a subtle bug in naive implementations.

**Priority + FIFO tie-breaking** — Workers always claim the highest-priority pending job. When priorities are equal, the earliest-enqueued job wins (strict FIFO), preventing starvation.

**Dead-letter queue** — After 3 retries, jobs move to `STATUS_DEAD` and are preserved on-chain for inspection. Dead jobs don't count toward the active `count`, so they don't block new enqueues. Authority can `purge_dead` to free slots or `close_queue` to recover rent.

**Permissionless stale GC** — `requeue_stale` can be called by anyone (no signer check). If a worker crashes mid-processing, any third party can unstick the queue after 5 minutes. This eliminates the need for a centralized monitor.

**Pause/unpause** — Authority can freeze the queue for maintenance. Paused queues reject `enqueue` and `dequeue` but allow `complete_job` and `fail_job` (so in-flight jobs can finish).

**PDA determinism** — Queue addresses are derived from `[b"queue", authority, name]`. Any client can compute the queue address without on-chain lookups.

---

## Instructions

| Instruction | Signer | Description |
|---|---|---|
| `initialize_queue(name, worker)` | authority | Create a new queue (16 empty slots) |
| `enqueue(job_type, payload, priority)` | authority | Add a job (priority 0-10) |
| `dequeue()` | worker | Claim highest-priority pending job (FIFO on ties) |
| `complete_job(job_id)` | worker | Mark job done, free slot |
| `fail_job(job_id, error)` | worker | Fail → retry or dead-letter |
| `requeue_stale()` | anyone | Requeue stuck Processing jobs (>5min) |
| `purge_dead()` | authority | Free dead-letter slots |
| `set_paused(bool)` | authority | Pause/unpause the queue |
| `update_worker(new_worker)` | authority | Reassign worker key |
| `close_queue()` | authority | Close queue, recover rent (must be empty) |

---

## Quick Start

### Prerequisites

```bash
# Install Rust
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

# Install Solana CLI
sh -c "$(curl -sSfL https://release.anza.xyz/stable/install)"

# Install Anchor
cargo install --git https://github.com/coral-xyz/anchor avm --locked
avm install latest && avm use latest
```

### Build & Test

```bash
git clone https://github.com/pino12033/solana-job-queue
cd solana-job-queue
yarn install
anchor test
```

**21 tests** covering: initialize, enqueue, priority dequeue, FIFO tie-breaking, complete, retry, dead-letter, purge, pause/unpause, slot reuse, close/rent recovery, and 6 negative tests (unauthorized, double-dequeue, invalid ID, overflow, invalid priority).

### Deploy to Devnet

```bash
solana config set --url devnet
solana airdrop 2

anchor build
anchor deploy
```

### Use the CLI

```bash
# Initialize a queue (your wallet = authority + worker in this demo)
npx ts-node client/cli.ts init "my-queue" $(solana-keygen pubkey)

# Enqueue some jobs
npx ts-node client/cli.ts enqueue <QUEUE_PDA> "send-email" '{"to":"user@example.com"}' 7
npx ts-node client/cli.ts enqueue <QUEUE_PDA> "resize-image" '{"url":"s3://img.jpg"}' 3
npx ts-node client/cli.ts enqueue <QUEUE_PDA> "push-notification" '{"type":"push"}' 9

# Check status
npx ts-node client/cli.ts status <QUEUE_PDA>

# Dequeue highest-priority job (priority 9 first)
npx ts-node client/cli.ts dequeue <QUEUE_PDA>

# Complete the job
npx ts-node client/cli.ts complete <QUEUE_PDA> 1
```

---

## Devnet Deployment

> **Program ID:** [`BJvGHPHA7gB83dgFM7XR7hXaemJrsr7z3z5PWKD7guoP`](https://explorer.solana.com/address/BJvGHPHA7gB83dgFM7XR7hXaemJrsr7z3z5PWKD7guoP?cluster=devnet)
>
> **Transaction links:**
> - Deploy: [`5FavZjb...`](https://explorer.solana.com/tx/5FavZjb4qhXK7yNZU7UtwzKghfmt1YnwBrSJPgYjDhpVTCxutvEZAfmdoGrbhZsSHuUeFf9rs3A9emDyMbQzdPXN?cluster=devnet)
> - Init queue: [`3ftW2Yt...`](https://explorer.solana.com/tx/3ftW2Yt6X5p5qXEdd6VDTD3PF5LBMZLJygvGBSXkKz35e3qTMsJMtMcayMKpSBjuwq68cCzKdg5YNQuGWzgbUmQh?cluster=devnet)
> - Enqueue (priority 9): [`4XwXLnC...`](https://explorer.solana.com/tx/4XwXLnCSYLNAg2imA8bJf1ozyDyE3HPZnM5N4Khcrogrr8SbahihRqnRqVRoHxLYWyzMFTB2bBhycah5mKE2uAXm?cluster=devnet)
> - Dequeue (highest priority): [`kq6pdEj...`](https://explorer.solana.com/tx/kq6pdEjkinZnck5ShLdFVCAhJ1ngoF7VnWDozokhHoe2vU82oPCWNfnsy1GW336r5EM6wHxRppGBWQ7Nw6S8B4k?cluster=devnet)
> - Complete job: [`3X7XpDD...`](https://explorer.solana.com/tx/3X7XpDDrnzGPjgtMjuZtHqz2E5Ww5iCjCzi2VA4iwUYr2XedHVq3sBoiLqT2TBPmgRUMCSxxZLaAhd5tYBZNDiK7?cluster=devnet)

---

## Test Suite (21/21 passing)

```
HAPPY PATH
  ✅ Initializes a queue with all slots empty
  ✅ Enqueues a job (ID starts at 1, not 0)
  ✅ Enqueues multiple jobs with different priorities
  ✅ Dequeues highest-priority job first (priority 9)
  ✅ FIFO on priority ties (same priority → earliest enqueued first)
  ✅ Completes a job — slot is freed (reusable)
  ✅ Fails a job → retries (back to pending)
  ✅ Dead-letters after max retries (3)
  ✅ Purges dead-letter jobs, freeing their slots
  ✅ Updates worker authority
  ✅ Pause blocks enqueue and dequeue

SECURITY & EDGE CASES
  ✅ Non-authority cannot enqueue
  ✅ Non-worker cannot dequeue
  ✅ Double-dequeue with single pending job → NoPendingJobs
  ✅ Complete non-existent job ID → JobNotFound
  ✅ Complete job ID 0 (reserved) → JobNotFound
  ✅ Priority > 10 → InvalidPriority

SLOT MANAGEMENT
  ✅ Slots properly reused after out-of-order completion
  ✅ Queue full → 17th enqueue rejected

LIFECYCLE
  ✅ Close queue recovers rent (+0.027 SOL)
  ✅ Close non-empty queue → QueueNotEmpty
```

---

## Real-World Use Cases

- **DeFi automation** — Queue liquidation checks, auto-compound harvests with priority scheduling
- **NFT pipelines** — Queue metadata generation, reveal scheduling, on-chain provenance
- **Cross-chain bridges** — Queue message relay with automatic retry + dead-letter guarantees
- **DAO operations** — Queue approved governance actions; pause during voting periods
- **AI inference** — Queue requests with on-chain payment; permissionless stale-job GC prevents stuck queues
- **Event-driven microservices** — Replace SQS/RabbitMQ with verifiable, trustless coordination

---

## Security Model

| Check | Implementation |
|---|---|
| Signer verification | `has_one = authority` / `has_one = worker` on every mutation |
| Overflow protection | `count < MAX_JOBS` before enqueue; `find_empty_slot` scans for STATUS_EMPTY |
| Job ID safety | IDs start at 1; ID 0 is explicitly rejected in `find_slot` |
| Retry cap | Max 3 retries; dead-letter preserves state without blocking the queue |
| Priority bound | Priority clamped to 0-10 via `require!(priority <= 10)` |
| Stale protection | `requeue_stale` is permissionless — anyone can unstick a frozen queue |
| Rent recovery | `close_queue` returns all lamports to authority (requires empty queue + no dead jobs) |
| Pause safety | Paused queue still allows `complete_job`/`fail_job` (in-flight jobs can finish) |

---

## License

MIT
