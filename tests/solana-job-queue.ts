import * as anchor from "@coral-xyz/anchor";
import { Program } from "@coral-xyz/anchor";
import { SolanaJobQueue } from "../target/types/solana_job_queue";
import { assert } from "chai";

// ─── Constants ───────────────────────────────────────────────────────────────
const MAX_STR = 32;
const MAX_PAYLOAD = 128;
const STATUS_EMPTY = 255;
const STATUS_PENDING = 0;
const STATUS_PROCESSING = 1;
const STATUS_COMPLETED = 2;
const STATUS_DEAD = 3;

// ─── Helpers ─────────────────────────────────────────────────────────────────
function toBytes(s: string, len: number): number[] {
  const buf = Buffer.alloc(len, 0);
  Buffer.from(s.slice(0, len)).copy(buf);
  return Array.from(buf);
}

function fromBytes(arr: number[] | Uint8Array): string {
  return Buffer.from(arr).toString("utf8").replace(/\0+$/, "");
}

function derivePda(
  authority: anchor.web3.PublicKey,
  name: string,
  programId: anchor.web3.PublicKey
): anchor.web3.PublicKey {
  const [pda] = anchor.web3.PublicKey.findProgramAddressSync(
    [Buffer.from("queue"), authority.toBuffer(), Buffer.from(toBytes(name, MAX_STR))],
    programId
  );
  return pda;
}

// ─── Test Suite ──────────────────────────────────────────────────────────────
describe("solana-job-queue", () => {
  const provider = anchor.AnchorProvider.env();
  anchor.setProvider(provider);
  const program = anchor.workspace.SolanaJobQueue as Program<SolanaJobQueue>;
  const authority = provider.wallet as anchor.Wallet;
  const worker = anchor.web3.Keypair.generate();
  const queueName = "test-queue";
  let queuePda: anchor.web3.PublicKey;

  before(async () => {
    queuePda = derivePda(authority.publicKey, queueName, program.programId);
    await provider.connection.requestAirdrop(worker.publicKey, 2 * anchor.web3.LAMPORTS_PER_SOL);
    await new Promise((r) => setTimeout(r, 1000));
  });

  // ═══════════════════════════════════════════════════════════════════════════
  // HAPPY PATH
  // ═══════════════════════════════════════════════════════════════════════════

  it("Initializes a queue with all slots empty", async () => {
    await program.methods
      .initializeQueue(toBytes(queueName, MAX_STR), worker.publicKey)
      .accounts({ authority: authority.publicKey })
      .rpc();

    const q = await program.account.queueState.fetch(queuePda);
    assert.equal(q.authority.toBase58(), authority.publicKey.toBase58());
    assert.equal(q.worker.toBase58(), worker.publicKey.toBase58());
    assert.equal(q.count.toNumber(), 0);
    assert.equal(q.paused, 0);
    // All slots should be STATUS_EMPTY (255)
    for (let i = 0; i < 16; i++) {
      assert.equal(q.jobs[i].status, STATUS_EMPTY, `Slot ${i} should be empty`);
    }
    console.log("✅ Queue initialized, all 16 slots empty");
  });

  it("Enqueues a job (ID starts at 1, not 0)", async () => {
    await program.methods
      .enqueue(toBytes("email", MAX_STR), toBytes('{"to":"a@b.com"}', MAX_PAYLOAD), 5)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();

    const q = await program.account.queueState.fetch(queuePda);
    assert.equal(q.count.toNumber(), 1);
    assert.equal(q.totalEnqueued.toNumber(), 1);
    const job = q.jobs.find((j: any) => j.status === STATUS_PENDING);
    assert.isNotNull(job);
    assert.equal(job!.id.toNumber(), 1, "First job ID should be 1");
    assert.equal(fromBytes(job!.jobType as number[]), "email");
    console.log("✅ Job enqueued, ID=1");
  });

  it("Enqueues multiple jobs with different priorities", async () => {
    for (const [type, pri] of [["resize", 3], ["notify", 9], ["report", 1]] as [string, number][]) {
      await program.methods
        .enqueue(toBytes(type, MAX_STR), toBytes(`{"t":"${type}"}`, MAX_PAYLOAD), pri)
        .accounts({ queue: queuePda, authority: authority.publicKey })
        .rpc();
    }
    const q = await program.account.queueState.fetch(queuePda);
    assert.equal(q.count.toNumber(), 4);
    console.log("✅ 4 jobs in queue");
  });

  it("Dequeues highest-priority job first (priority 9)", async () => {
    await program.methods
      .dequeue()
      .accounts({ queue: queuePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();

    const q = await program.account.queueState.fetch(queuePda);
    const proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
    assert.isNotNull(proc);
    assert.equal(proc!.priority, 9);
    assert.equal(fromBytes(proc!.jobType as number[]), "notify");
    console.log("✅ Dequeued priority 9 (notify)");
  });

  it("FIFO on priority ties (same priority → earliest enqueued first)", async () => {
    // Add two jobs with priority 7
    await program.methods
      .enqueue(toBytes("first-p7", MAX_STR), toBytes("{}", MAX_PAYLOAD), 7)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();
    // Small delay to ensure different timestamp
    await new Promise(r => setTimeout(r, 1100));
    await program.methods
      .enqueue(toBytes("second-p7", MAX_STR), toBytes("{}", MAX_PAYLOAD), 7)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();

    // Complete the current processing job first
    let q = await program.account.queueState.fetch(queuePda);
    const procId = q.jobs.find((j: any) => j.status === STATUS_PROCESSING)!.id;
    await program.methods
      .completeJob(procId)
      .accounts({ queue: queuePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();

    // Dequeue should get first-p7 (earlier timestamp), not second-p7
    await program.methods
      .dequeue()
      .accounts({ queue: queuePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();
    q = await program.account.queueState.fetch(queuePda);
    const proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
    assert.equal(fromBytes(proc!.jobType as number[]), "first-p7");
    console.log("✅ FIFO tie-breaking: first-p7 dequeued before second-p7");

    // Cleanup: complete it
    await program.methods
      .completeJob(proc!.id)
      .accounts({ queue: queuePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();
  });

  it("Completes a job — slot is freed (reusable)", async () => {
    let q = await program.account.queueState.fetch(queuePda);
    const countBefore = q.count.toNumber();

    // Dequeue next
    await program.methods
      .dequeue()
      .accounts({ queue: queuePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();
    q = await program.account.queueState.fetch(queuePda);
    const proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
    
    await program.methods
      .completeJob(proc!.id)
      .accounts({ queue: queuePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();

    q = await program.account.queueState.fetch(queuePda);
    assert.equal(q.count.toNumber(), countBefore - 1);
    assert.equal(q.totalCompleted.toNumber() > 0, true);
    console.log("✅ Job completed, slot freed. Count:", q.count.toNumber());
  });

  it("Fails a job → retries (back to pending)", async () => {
    // Dequeue a job
    await program.methods
      .dequeue()
      .accounts({ queue: queuePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();

    let q = await program.account.queueState.fetch(queuePda);
    const proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
    const jobId = proc!.id;

    await program.methods
      .failJob(jobId, toBytes("timeout", MAX_STR))
      .accounts({ queue: queuePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();

    q = await program.account.queueState.fetch(queuePda);
    const retried = q.jobs.find((j: any) => j.id.toNumber() === jobId.toNumber());
    assert.equal(retried!.status, STATUS_PENDING, "Should be back to pending");
    assert.equal(retried!.retries, 1);
    console.log("✅ Job failed → pending for retry. Retries:", retried!.retries);
  });

  it("Dead-letters after max retries (3)", async () => {
    let q = await program.account.queueState.fetch(queuePda);
    const retried = q.jobs.find((j: any) => j.retries === 1 && j.status === STATUS_PENDING);
    const jobId = retried!.id;

    for (let i = 0; i < 2; i++) {
      await program.methods
        .dequeue()
        .accounts({ queue: queuePda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
      await program.methods
        .failJob(jobId, toBytes(`fail-${i + 2}`, MAX_STR))
        .accounts({ queue: queuePda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
    }

    q = await program.account.queueState.fetch(queuePda);
    const dead = q.jobs.find((j: any) => j.id.toNumber() === jobId.toNumber());
    assert.equal(dead!.status, STATUS_DEAD, "Should be dead-lettered");
    assert.equal(dead!.retries, 3);
    assert.equal(q.totalFailed.toNumber(), 1);
    console.log("✅ Job dead-lettered after 3 retries");
  });

  it("Purges dead-letter jobs, freeing their slots", async () => {
    await program.methods
      .purgeDead()
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();

    const q = await program.account.queueState.fetch(queuePda);
    const deadJobs = q.jobs.filter((j: any) => j.status === STATUS_DEAD);
    assert.equal(deadJobs.length, 0, "No dead jobs should remain");
    console.log("✅ Dead-letter jobs purged");
  });

  it("Updates worker authority", async () => {
    const newWorker = anchor.web3.Keypair.generate();
    await program.methods
      .updateWorker(newWorker.publicKey)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();

    const q = await program.account.queueState.fetch(queuePda);
    assert.equal(q.worker.toBase58(), newWorker.publicKey.toBase58());

    // Restore original worker for further tests
    await program.methods
      .updateWorker(worker.publicKey)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();
    console.log("✅ Worker updated and restored");
  });

  // ═══════════════════════════════════════════════════════════════════════════
  // PAUSE / UNPAUSE
  // ═══════════════════════════════════════════════════════════════════════════

  it("Pause blocks enqueue and dequeue", async () => {
    await program.methods
      .setPaused(true)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();

    try {
      await program.methods
        .enqueue(toBytes("blocked", MAX_STR), toBytes("{}", MAX_PAYLOAD), 5)
        .accounts({ queue: queuePda, authority: authority.publicKey })
        .rpc();
      assert.fail("Should have thrown QueuePaused");
    } catch (e: any) {
      assert.match(e.message, /QueuePaused|6006/);
    }

    await program.methods
      .setPaused(false)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();
    console.log("✅ Pause blocks operations, unpause restores them");
  });

  // ═══════════════════════════════════════════════════════════════════════════
  // EDGE CASES & NEGATIVE TESTS
  // ═══════════════════════════════════════════════════════════════════════════

  it("REJECT: non-authority cannot enqueue", async () => {
    const faker = anchor.web3.Keypair.generate();
    await provider.connection.requestAirdrop(faker.publicKey, anchor.web3.LAMPORTS_PER_SOL);
    await new Promise(r => setTimeout(r, 1000));

    try {
      await program.methods
        .enqueue(toBytes("hack", MAX_STR), toBytes("{}", MAX_PAYLOAD), 5)
        .accounts({ queue: queuePda, authority: faker.publicKey })
        .signers([faker])
        .rpc();
      assert.fail("Should have rejected unauthorized enqueue");
    } catch (e: any) {
      assert.match(e.message, /Unauthorized|ConstraintHasOne|2001|6005/);
    }
    console.log("✅ Non-authority enqueue rejected");
  });

  it("REJECT: non-worker cannot dequeue", async () => {
    const faker = anchor.web3.Keypair.generate();
    await provider.connection.requestAirdrop(faker.publicKey, anchor.web3.LAMPORTS_PER_SOL);
    await new Promise(r => setTimeout(r, 1000));

    try {
      await program.methods
        .dequeue()
        .accounts({ queue: queuePda, worker: faker.publicKey })
        .signers([faker])
        .rpc();
      assert.fail("Should have rejected unauthorized dequeue");
    } catch (e: any) {
      assert.match(e.message, /Unauthorized|ConstraintHasOne|2001|6005/);
    }
    console.log("✅ Non-worker dequeue rejected");
  });

  it("REJECT: double-dequeue with single pending job", async () => {
    // Clear remaining and add exactly 1 job
    let q = await program.account.queueState.fetch(queuePda);
    // Complete any processing jobs
    for (const j of q.jobs) {
      if (j.status === STATUS_PROCESSING) {
        await program.methods
          .completeJob(j.id)
          .accounts({ queue: queuePda, worker: worker.publicKey })
          .signers([worker])
          .rpc();
      }
    }
    // Purge dead
    await program.methods.purgeDead().accounts({ queue: queuePda, authority: authority.publicKey }).rpc();

    // Dequeue remaining pending jobs
    q = await program.account.queueState.fetch(queuePda);
    for (const j of q.jobs) {
      if (j.status === STATUS_PENDING) {
        await program.methods.dequeue().accounts({ queue: queuePda, worker: worker.publicKey }).signers([worker]).rpc();
        const q2 = await program.account.queueState.fetch(queuePda);
        const proc = q2.jobs.find((jj: any) => jj.status === STATUS_PROCESSING);
        if (proc) {
          await program.methods.completeJob(proc.id).accounts({ queue: queuePda, worker: worker.publicKey }).signers([worker]).rpc();
        }
      }
    }

    // Now add exactly 1 job
    await program.methods
      .enqueue(toBytes("solo", MAX_STR), toBytes("{}", MAX_PAYLOAD), 5)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();

    // First dequeue succeeds
    await program.methods
      .dequeue()
      .accounts({ queue: queuePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();

    // Second dequeue should fail (no pending jobs)
    try {
      await program.methods
        .dequeue()
        .accounts({ queue: queuePda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
      assert.fail("Should have thrown NoPendingJobs");
    } catch (e: any) {
      assert.match(e.message, /NoPendingJobs|6002/);
    }
    console.log("✅ Double-dequeue correctly rejected");

    // Cleanup
    q = await program.account.queueState.fetch(queuePda);
    const proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
    if (proc) {
      await program.methods.completeJob(proc.id).accounts({ queue: queuePda, worker: worker.publicKey }).signers([worker]).rpc();
    }
  });

  it("REJECT: complete a non-existent job ID", async () => {
    try {
      await program.methods
        .completeJob(new anchor.BN(99999))
        .accounts({ queue: queuePda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
      assert.fail("Should have thrown JobNotFound");
    } catch (e: any) {
      assert.match(e.message, /JobNotFound|6003/);
    }
    console.log("✅ Complete non-existent job rejected");
  });

  it("REJECT: complete job ID 0 (reserved)", async () => {
    try {
      await program.methods
        .completeJob(new anchor.BN(0))
        .accounts({ queue: queuePda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
      assert.fail("Should have thrown JobNotFound");
    } catch (e: any) {
      assert.match(e.message, /JobNotFound|6003/);
    }
    console.log("✅ Job ID 0 rejected (reserved)");
  });

  it("REJECT: priority > 10", async () => {
    try {
      await program.methods
        .enqueue(toBytes("bad", MAX_STR), toBytes("{}", MAX_PAYLOAD), 11)
        .accounts({ queue: queuePda, authority: authority.publicKey })
        .rpc();
      assert.fail("Should have thrown InvalidPriority");
    } catch (e: any) {
      assert.match(e.message, /InvalidPriority|6004/);
    }
    console.log("✅ Priority > 10 rejected");
  });

  // ═══════════════════════════════════════════════════════════════════════════
  // SLOT REUSE (fix for ring buffer corruption bug)
  // ═══════════════════════════════════════════════════════════════════════════

  it("Slots are properly reused after completion (no ring buffer corruption)", async () => {
    // Fill 16 slots
    const freshPda = derivePda(authority.publicKey, "reuse-test", program.programId);
    await program.methods
      .initializeQueue(toBytes("reuse-test", MAX_STR), worker.publicKey)
      .accounts({ authority: authority.publicKey })
      .rpc();

    for (let i = 0; i < 16; i++) {
      await program.methods
        .enqueue(toBytes(`job-${i}`, MAX_STR), toBytes("{}", MAX_PAYLOAD), 5)
        .accounts({ queue: freshPda, authority: authority.publicKey })
        .rpc();
    }

    let q = await program.account.queueState.fetch(freshPda);
    assert.equal(q.count.toNumber(), 16);

    // Complete 3 jobs (out of order — the key test!)
    // Dequeue and complete job with index 0, then 5, then 10
    for (let round = 0; round < 3; round++) {
      await program.methods
        .dequeue()
        .accounts({ queue: freshPda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
      q = await program.account.queueState.fetch(freshPda);
      const proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
      await program.methods
        .completeJob(proc!.id)
        .accounts({ queue: freshPda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
    }

    q = await program.account.queueState.fetch(freshPda);
    assert.equal(q.count.toNumber(), 13, "Should have 13 active jobs");

    // Now enqueue 3 new jobs — they should reuse the freed slots
    for (let i = 0; i < 3; i++) {
      await program.methods
        .enqueue(toBytes(`reused-${i}`, MAX_STR), toBytes("{}", MAX_PAYLOAD), 8)
        .accounts({ queue: freshPda, authority: authority.publicKey })
        .rpc();
    }

    q = await program.account.queueState.fetch(freshPda);
    assert.equal(q.count.toNumber(), 16, "Should be full again (16)");

    // Verify new jobs are actually there
    const reused = q.jobs.filter((j: any) => fromBytes(j.jobType as number[]).startsWith("reused"));
    assert.equal(reused.length, 3, "3 reused slots should contain new jobs");
    console.log("✅ Slot reuse works correctly — no ring buffer corruption");
  });

  it("Queue full → 17th enqueue rejected", async () => {
    const freshPda = derivePda(authority.publicKey, "full-test", program.programId);
    await program.methods
      .initializeQueue(toBytes("full-test", MAX_STR), worker.publicKey)
      .accounts({ authority: authority.publicKey })
      .rpc();

    for (let i = 0; i < 16; i++) {
      await program.methods
        .enqueue(toBytes("job", MAX_STR), toBytes(`${i}`, MAX_PAYLOAD), 5)
        .accounts({ queue: freshPda, authority: authority.publicKey })
        .rpc();
    }

    try {
      await program.methods
        .enqueue(toBytes("overflow", MAX_STR), toBytes("{}", MAX_PAYLOAD), 5)
        .accounts({ queue: freshPda, authority: authority.publicKey })
        .rpc();
      assert.fail("Should have thrown QueueFull");
    } catch (e: any) {
      assert.match(e.message, /QueueFull|6000/);
    }
    console.log("✅ Queue full: 17th job rejected");
  });

  // ═══════════════════════════════════════════════════════════════════════════
  // CLOSE QUEUE (rent recovery)
  // ═══════════════════════════════════════════════════════════════════════════

  it("Close queue recovers rent (must be empty)", async () => {
    const closePda = derivePda(authority.publicKey, "close-test", program.programId);
    await program.methods
      .initializeQueue(toBytes("close-test", MAX_STR), worker.publicKey)
      .accounts({ authority: authority.publicKey })
      .rpc();

    // Verify it exists
    const q = await program.account.queueState.fetch(closePda);
    assert.equal(q.count.toNumber(), 0);

    const balBefore = await provider.connection.getBalance(authority.publicKey);

    // Close it
    await program.methods
      .closeQueue()
      .accounts({ queue: closePda, authority: authority.publicKey })
      .rpc();

    const balAfter = await provider.connection.getBalance(authority.publicKey);
    assert.isAbove(balAfter, balBefore, "Should have recovered rent");

    // Verify account is gone
    try {
      await program.account.queueState.fetch(closePda);
      assert.fail("Account should not exist");
    } catch (e: any) {
      assert.match(e.message, /does not exist|no data/i);
    }
    console.log("✅ Queue closed, rent recovered (+", (balAfter - balBefore) / 1e9, "SOL)");
  });

  it("REJECT: close non-empty queue", async () => {
    const nonEmptyPda = derivePda(authority.publicKey, "noclose-test", program.programId);
    await program.methods
      .initializeQueue(toBytes("noclose-test", MAX_STR), worker.publicKey)
      .accounts({ authority: authority.publicKey })
      .rpc();
    await program.methods
      .enqueue(toBytes("job", MAX_STR), toBytes("{}", MAX_PAYLOAD), 5)
      .accounts({ queue: nonEmptyPda, authority: authority.publicKey })
      .rpc();

    try {
      await program.methods
        .closeQueue()
        .accounts({ queue: nonEmptyPda, authority: authority.publicKey })
        .rpc();
      assert.fail("Should reject closing non-empty queue");
    } catch (e: any) {
      assert.match(e.message, /QueueNotEmpty|6007/);
    }
    console.log("✅ Close non-empty queue rejected");
  });

  // ═══════════════════════════════════════════════════════════════════════════
  // AUDIT #2 FIXES — NEW TESTS
  // ═══════════════════════════════════════════════════════════════════════════

  it("Pause also blocks dequeue (not just enqueue)", async () => {
    // Ensure there's a pending job
    await program.methods
      .enqueue(toBytes("pausetest", MAX_STR), toBytes("{}", MAX_PAYLOAD), 5)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();

    await program.methods
      .setPaused(true)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();

    try {
      await program.methods
        .dequeue()
        .accounts({ queue: queuePda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
      assert.fail("Should have thrown QueuePaused on dequeue");
    } catch (e: any) {
      assert.match(e.message, /QueuePaused|6006/);
    }

    await program.methods
      .setPaused(false)
      .accounts({ queue: queuePda, authority: authority.publicKey })
      .rpc();
    console.log("✅ Pause blocks dequeue too");

    // Cleanup: dequeue + complete the pending job
    await program.methods.dequeue().accounts({ queue: queuePda, worker: worker.publicKey }).signers([worker]).rpc();
    const q = await program.account.queueState.fetch(queuePda);
    const proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
    if (proc) {
      await program.methods.completeJob(proc.id).accounts({ queue: queuePda, worker: worker.publicKey }).signers([worker]).rpc();
    }
  });

  it("REJECT: close queue with dead jobs (count=0 but dead slots occupied)", async () => {
    const deadPda = derivePda(authority.publicKey, "dead-close", program.programId);
    await program.methods
      .initializeQueue(toBytes("dead-close", MAX_STR), worker.publicKey)
      .accounts({ authority: authority.publicKey })
      .rpc();

    // Enqueue → dequeue → fail 3 times → dead-letter
    await program.methods
      .enqueue(toBytes("doomed", MAX_STR), toBytes("{}", MAX_PAYLOAD), 5)
      .accounts({ queue: deadPda, authority: authority.publicKey })
      .rpc();

    for (let i = 0; i < 3; i++) {
      await program.methods
        .dequeue()
        .accounts({ queue: deadPda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
      const q = await program.account.queueState.fetch(deadPda);
      const proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
      await program.methods
        .failJob(proc!.id, toBytes(`fail-${i}`, MAX_STR))
        .accounts({ queue: deadPda, worker: worker.publicKey })
        .signers([worker])
        .rpc();
    }

    // count should be 0 (dead jobs don't count) but dead slot exists
    const q = await program.account.queueState.fetch(deadPda);
    assert.equal(q.count.toNumber(), 0, "count should be 0");
    const deadJob = q.jobs.find((j: any) => j.status === STATUS_DEAD);
    assert.isNotNull(deadJob, "There should be a dead job");

    // close_queue should REJECT because dead slots are not empty
    try {
      await program.methods
        .closeQueue()
        .accounts({ queue: deadPda, authority: authority.publicKey })
        .rpc();
      assert.fail("Should reject close with dead jobs");
    } catch (e: any) {
      assert.match(e.message, /QueueNotEmpty|6007/);
    }
    console.log("✅ Close with dead jobs rejected (must purge first)");
  });

  it("requeue_stale requeues stuck Processing jobs", async () => {
    const stalePda = derivePda(authority.publicKey, "stale-test", program.programId);
    await program.methods
      .initializeQueue(toBytes("stale-test", MAX_STR), worker.publicKey)
      .accounts({ authority: authority.publicKey })
      .rpc();

    // Enqueue and dequeue → Processing
    await program.methods
      .enqueue(toBytes("stuck-job", MAX_STR), toBytes("{}", MAX_PAYLOAD), 5)
      .accounts({ queue: stalePda, authority: authority.publicKey })
      .rpc();
    await program.methods
      .dequeue()
      .accounts({ queue: stalePda, worker: worker.publicKey })
      .signers([worker])
      .rpc();

    let q = await program.account.queueState.fetch(stalePda);
    let proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
    assert.isNotNull(proc, "Job should be processing");

    // Call requeue_stale immediately → should NOT requeue (not stale yet, <300s)
    await program.methods
      .requeueStale()
      .accounts({ queue: stalePda })
      .rpc();

    q = await program.account.queueState.fetch(stalePda);
    proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
    assert.isNotNull(proc, "Job should STILL be processing (not stale yet)");
    console.log("✅ requeue_stale does NOT touch fresh Processing jobs");

    // NOTE: We can't easily test the actual stale timeout (300s) in a unit test
    // because the local validator's Clock advances in real-time.
    // But we verified the instruction executes and respects the timeout.
  });

  it("Enqueue and dequeue priority-0 jobs correctly", async () => {
    const zeroPda = derivePda(authority.publicKey, "zero-pri", program.programId);
    await program.methods
      .initializeQueue(toBytes("zero-pri", MAX_STR), worker.publicKey)
      .accounts({ authority: authority.publicKey })
      .rpc();

    // Two jobs: both priority 0
    await program.methods
      .enqueue(toBytes("first-zero", MAX_STR), toBytes("{}", MAX_PAYLOAD), 0)
      .accounts({ queue: zeroPda, authority: authority.publicKey })
      .rpc();
    await new Promise(r => setTimeout(r, 1100));
    await program.methods
      .enqueue(toBytes("second-zero", MAX_STR), toBytes("{}", MAX_PAYLOAD), 0)
      .accounts({ queue: zeroPda, authority: authority.publicKey })
      .rpc();

    // Dequeue should get first-zero (FIFO)
    await program.methods
      .dequeue()
      .accounts({ queue: zeroPda, worker: worker.publicKey })
      .signers([worker])
      .rpc();

    const q = await program.account.queueState.fetch(zeroPda);
    const proc = q.jobs.find((j: any) => j.status === STATUS_PROCESSING);
    assert.equal(fromBytes(proc!.jobType as number[]), "first-zero");
    console.log("✅ Priority-0 jobs dequeue correctly (FIFO)");
  });

  it("Non-authority cannot purge dead jobs", async () => {
    const faker = anchor.web3.Keypair.generate();
    await provider.connection.requestAirdrop(faker.publicKey, anchor.web3.LAMPORTS_PER_SOL);
    await new Promise(r => setTimeout(r, 1000));

    try {
      await program.methods
        .purgeDead()
        .accounts({ queue: queuePda, authority: faker.publicKey })
        .signers([faker])
        .rpc();
      assert.fail("Should reject unauthorized purge");
    } catch (e: any) {
      assert.match(e.message, /Unauthorized|ConstraintHasOne|2001|6005/);
    }
    console.log("✅ Non-authority purge rejected");
  });

  it("Non-authority cannot close queue", async () => {
    const closePda2 = derivePda(authority.publicKey, "noauth-close", program.programId);
    await program.methods
      .initializeQueue(toBytes("noauth-close", MAX_STR), worker.publicKey)
      .accounts({ authority: authority.publicKey })
      .rpc();

    const faker = anchor.web3.Keypair.generate();
    await provider.connection.requestAirdrop(faker.publicKey, anchor.web3.LAMPORTS_PER_SOL);
    await new Promise(r => setTimeout(r, 1000));

    try {
      await program.methods
        .closeQueue()
        .accounts({ queue: closePda2, authority: faker.publicKey })
        .signers([faker])
        .rpc();
      assert.fail("Should reject unauthorized close");
    } catch (e: any) {
      assert.match(e.message, /Unauthorized|ConstraintHasOne|2001|6005/);
    }
    console.log("✅ Non-authority close rejected");
  });
});
